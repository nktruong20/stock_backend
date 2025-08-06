const axios = require('axios');
// Thay URL, key theo DevTools của SSI nếu khác
const BASE = 'https://ssi.com.vn/api/stock';

async function fetchQuote(symbol) {
  const { data } = await axios.get(`${BASE}/quote`, { params: { symbol } });
  const j = data.data;
  return {
    source: 'ssi',
    price: j.lastPrice,
    change: j.change,
    time: j.ts
  };
}

module.exports = { fetchQuote };
