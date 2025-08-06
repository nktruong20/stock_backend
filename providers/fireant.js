const axios = require('axios');
const BASE = 'https://fireant.vn/api/stock';

// dùng một axios instance chung để gắn header
const api = axios.create({
  baseURL: BASE,
  headers: {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)',
    Referer: 'https://fireant.vn/',
    Accept: 'application/json'
  },
  timeout: 5000
});

async function fetchQuote(symbol) {
  const { data } = await api.get('/quote', { params: { symbol } });
  return {
    source: 'fireant',
    price: data.price,
    change: data.change,
    time: data.ts || data.timestamp
  };
}

async function fetchHistory(symbol, period = '1M') {
  const { data } = await api.get('/history', { params: { symbol, period } });
  return (data.history || []).map(r => ({
    date: r.date,
    open: r.open,
    high: r.high,
    low: r.low,
    close: r.close,
    volume: r.volume || 0
  }));
}

module.exports = { fetchQuote, fetchHistory };
