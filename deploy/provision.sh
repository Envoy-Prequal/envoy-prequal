#!/usr/bin/env bash
# Provision a bare Xeon box into a single-node Prequal bench testbed, like daisy.
# Idempotent. Run as root, e.g.:  ssh <box> 'sudo bash -s' < deploy/provision.sh
#
# Kernel changes (SMT-off, module loads) are EPHEMERAL — they revert on reboot, so
# re-run this after any reboot. Everything is applied before k3s starts (clean bring-up,
# no veth/addrtype/tcp/CoreDNS cascade).
set -euo pipefail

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
modprobe -a veth xt_addrtype xt_tcpudp xt_statistic xt_recent xt_multiport xt_nat

echo "== 3/5 write k3s config + install $K3S_VERSION =="
mkdir -p /etc/rancher/k3s
cat >/etc/rancher/k3s/config.yaml <<'EOF'
disable:
  - traefik
disable-network-policy: true
kubelet-arg:
  - "cpu-manager-policy=static"
  - "cpu-manager-policy-options=full-pcpus-only=true"
  - "reserved-cpus=0"
  - "kube-reserved=cpu=500m"
kube-proxy-arg:
  - "masquerade-all=true"
EOF
if k3s --version 2>/dev/null | grep -q "$K3S_VERSION"; then
  systemctl restart k3s
else
  curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION=$K3S_VERSION sh -
fi
for _ in $(seq 1 60); do [ -f /etc/rancher/k3s/k3s.yaml ] && break; sleep 1; done
chown "$KUBE_OWNER" /etc/rancher/k3s/k3s.yaml

echo "== 4/5 nerdctl-full + buildkit (build images into k3s containerd) =="
if [ ! -x /usr/local/bin/nerdctl ]; then
  curl -sSL -o /tmp/nerdctl.tgz \
    "https://github.com/containerd/nerdctl/releases/download/v${NERDCTL_VERSION}/nerdctl-full-${NERDCTL_VERSION}-linux-amd64.tar.gz"
  tar -C /usr/local -xzf /tmp/nerdctl.tgz && rm -f /tmp/nerdctl.tgz
fi
systemctl daemon-reload
systemctl enable --now buildkit   # nerdctl-full ships the unit but doesn't start it

echo "== chaos mesh v2.8.2 (matches daisy; idle until the antagonist phase) =="
command -v helm >/dev/null || curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-4 | bash
helm repo add chaos-mesh https://charts.chaos-mesh.org >/dev/null && helm repo update >/dev/null
helm upgrade --install chaos-mesh chaos-mesh/chaos-mesh --version 2.8.2 -n chaos-mesh --create-namespace \
  --set chaosDaemon.runtime=containerd --set chaosDaemon.socketPath=/run/k3s/containerd/containerd.sock

echo "== 5/5 verify =="
kubectl wait --for=condition=Ready node --all --timeout=120s
kubectl -n kube-system rollout restart deploy/coredns >/dev/null   # re-attempt now that kube-proxy
kubectl -n kube-system rollout status deploy/coredns --timeout=120s  # rules exist → confirms DNS works
kubectl get node -o jsonpath='node={.items[0].metadata.name} cap={.items[0].status.capacity.cpu} alloc={.items[0].status.allocatable.cpu}'
echo "  nproc=$(nproc) (expect 12); kubeconfig owner=$(stat -c %U /etc/rancher/k3s/k3s.yaml)"
echo "PROVISION OK"