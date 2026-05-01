const express = require('express');
const fetch = require('node-fetch');

const app = express();
const NAME = process.env.SERVICE_NAME || 'svc';
const PORT = process.env.PORT || 3000;

app.get('/work', async (req, res) => {
  const depth = parseInt(req.query.depth || '0', 10);
  console.log(`${NAME} got /work depth=${depth}`);

  await new Promise((resolve) => setTimeout(resolve, Math.floor(Math.random() * 50)));

  if (depth > 0) {
    try {
      await fetch(`http://envoy:10000/work?depth=${depth - 1}`);
    } catch (error) {
      console.error('forward failed:', error.message);
    }
  }

  res.json({ service: NAME, depth });
});

app.listen(PORT, () => {
  console.log(`${NAME} listening on ${PORT}`);
});

// Generate continuous load by making requests to Envoy every 500ms
setInterval(async () => {
  try {
    await fetch('http://envoy:10000/work?depth=3');
  } catch (error) {
    // Silently ignore errors during load generation
  }
}, 500);