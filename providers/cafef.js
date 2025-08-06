const axios = require('axios');
const cheerio = require('cheerio');
// Ví dụ: https://s.cafef.vn/Lich-su-giao-dich-SSI-1.chn
const BASE = 'https://s.cafef.vn/Lich-su-giao-dich-';

async function fetchHistory(symbol, period = '1M') {
  const days = parseInt(period, 10) || 30;
  const { data } = await axios.get(`${BASE}${symbol}-1.chn`);
  const $ = cheerio.load(data);
  const rows = $('table#tblLSGD tr').slice(1, days + 1);

  return rows.map((i, tr) => {
    const cols = $(tr).find('td').map((i, td) =>
      $(td).text().trim().replace(/,/g, '')
    ).get();
    return {
      date: cols[0],
      open: +cols[1],
      high: +cols[2],
      low: +cols[3],
      close: +cols[4],
      volume: parseInt(cols[5], 10)
    };
  }).get();
}

module.exports = { fetchHistory };
