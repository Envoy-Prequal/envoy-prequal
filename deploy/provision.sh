#!/usr/bin/env bash
# Provision a bare Xeon box into a Prequal bench node. Idempotent. Run as root:
#   server (control plane + client box):  ssh <box> 'sudo bash -s' < deploy/provision.sh
#   agent  (backend box):  ssh <box> 'sudo K3S_URL=https://<server>:6443 K3S_TOKEN=<token> bash -s -- agent' < deploy/provision.sh
# The join token lives on the server at /var/lib/rancher/k3s/server/node-token (root-only).
#
# Kernel changes (SMT-off, module loads) are EPHEMERAL — they revert on reboot, so
# re-run this after any reboot. Everything is applied before k3s starts (clean bring-up,
# no veth/addrtype/tcp/CoreDNS cascade).
set -euo pipefail

ROLE=${1:-server}   # server (default) | agent
if [ "$ROLE" = agent ] && { [ -z "${K3S_URL:-}" ] || [ -z "${K3S_TOKEN:-}" ]; }; then
  echo "agent mode needs K3S_URL and K3S_TOKEN"; exit 1
fi

ip route show default | grep -q . || ip route add default via 10.10.2.80
resolvectl dns eno2 2>/dev/null | grep -qE '([0-9]{1,3}\.){3}[0-9]' || resolvectl dns eno2 1.1.1.1

K3S_VERSION=v1.35.5+k3s1
NERDCTL_VERSION=2.0.3              # match daisy's `nerdctl --version` if it differs
KUBE_OWNER=${SUDO_USER:-root}     # the root install leaves k3s.yaml root-only; hand it to
                                  # the login user so non-root kubectl / run_k8s.py work
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml

[ "$(id -u)" -eq 0 ] || { echo "run as root (sudo)"; exit 1; }

echo "== 1/5 disable SMT (ephemeral; before k3s so cpu-manager pins 12 real cores) =="
[ -w /sys/devices/system/cpu/smt/control ] && echo off >/sys/devices/system/cpu/smt/control

echo "== 2/5 load netfilter modules this kernel won't auto-load (ephemeral) =="
for m in veth xt_addrtype xt_tcpudp xt_statistic xt_recent xt_multiport xt_nat; do
  modprobe "$m" 2>/dev/null || echo "WARN: $m not loadable (builtin or absent on $(uname -r))"
done

echo "== 3/5 write k3s config + install $K3S_VERSION ($ROLE) =="
mkdir -p /etc/rancher/k3s
{
  if [ "$ROLE" = server ]; then
    cat <<'EOF'
disable:
  - traefik
disable-network-policy: true
EOF
  fi
  cat <<'EOF'
kubelet-arg:
  - "cpu-manager-policy=static"
  - "cpu-manager-policy-options=full-pcpus-only=true"
  - "reserved-cpus=0"
  - "kube-reserved=cpu=500m"
kube-proxy-arg:
  - "masquerade-all=true"
EOF
} >/etc/rancher/k3s/config.yaml
UNIT=k3s; [ "$ROLE" = agent ] && UNIT=k3s-agent
if k3s --version 2>/dev/null | grep -q "$K3S_VERSION" && systemctl list-unit-files | grep -q "^$UNIT.service"; then
  systemctl restart "$UNIT"
else
  # get.k3s.io installs an agent when K3S_URL is set, a server otherwise
  curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION=$K3S_VERSION K3S_URL=${K3S_URL:-} K3S_TOKEN=${K3S_TOKEN:-} sh -
fi
if [ "$ROLE" = server ]; then
  for _ in $(seq 1 60); do [ -f /etc/rancher/k3s/k3s.yaml ] && break; sleep 1; done
  chown "$KUBE_OWNER" /etc/rancher/k3s/k3s.yaml
fi

echo "== 4/5 nerdctl-full + buildkit (build images into k3s containerd) =="
if [ ! -x /usr/local/bin/nerdctl ]; then
  curl -sSL -o /tmp/nerdctl.tgz \
    "https://github.com/containerd/nerdctl/releases/download/v${NERDCTL_VERSION}/nerdctl-full-${NERDCTL_VERSION}-linux-amd64.tar.gz"
  tar -C /usr/local -xzf /tmp/nerdctl.tgz && rm -f /tmp/nerdctl.tgz
fi
systemctl daemon-reload
systemctl enable --now buildkit   # nerdctl-full ships the unit but doesn't start it

if [ "$ROLE" = server ]; then
  echo "== chaos mesh v2.8.2 (its daemonset covers agents as they join) =="
  command -v helm >/dev/null || curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-4 | bash
  helm repo add chaos-mesh https://charts.chaos-mesh.org >/dev/null && helm repo update >/dev/null
  helm upgrade --install chaos-mesh chaos-mesh/chaos-mesh --version 2.8.2 -n chaos-mesh --create-namespace \
    --set chaosDaemon.runtime=containerd --set chaosDaemon.socketPath=/run/k3s/containerd/containerd.sock

  echo "== 5/5 verify (server) =="
  kubectl wait --for=condition=Ready node --all --timeout=120s
  kubectl -n kube-system rollout restart deploy/coredns >/dev/null   # re-attempt now that kube-proxy
  kubectl -n kube-system rollout status deploy/coredns --timeout=120s  # rules exist → confirms DNS works
  kubectl get node -o jsonpath='node={.items[0].metadata.name} cap={.items[0].status.capacity.cpu} alloc={.items[0].status.allocatable.cpu}'
  echo "  nproc=$(nproc) (expect 12); kubeconfig owner=$(stat -c %U /etc/rancher/k3s/k3s.yaml)"
  echo "  then label roles: kubectl label node <client> prequal/role=client && kubectl label node <backend...> prequal/role=backend"
else
  echo "== 5/5 verify (agent) =="
  systemctl is-active "$UNIT"
  echo "  joined ${K3S_URL}; from the server: kubectl get nodes && kubectl label node $(hostname) prequal/role=backend"
fi
echo "PROVISION OK"