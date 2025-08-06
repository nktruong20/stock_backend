require('dotenv').config();

const express   = require('express');
const cors      = require('cors');
const mongoose  = require('mongoose');
const yf        = require('yahoo-finance2').default;
const axios     = require('axios');
const xml2js    = require('xml2js');
const bcrypt    = require('bcryptjs');
const jwt       = require('jsonwebtoken');
const cron      = require('node-cron');

const http      = require('http');
const { Server } = require('socket.io');

// ————————————————————————————————————————————————————————————
// 1. Connect to MongoDB & Seed Symbols
// ————————————————————————————————————————————————————————————
mongoose.connect(process.env.MONGO_URI, {
  useNewUrlParser:    true,
  useUnifiedTopology: true,
})
.then(async () => {
  console.log('✅ MongoDB connected');
  const count = await Symbol.countDocuments();
  if (count === 0) {
    const initial = [
      'AAPL','GOOG','MSFT','AMZN','TSLA','NFLX',
      'FPT.VN','VCF.VN','VNM.VN','SSI.VN','VCB.VN',
      'RIVN','NVDA','META','IBM','ORCL'
    ].map(code => ({ code }));
    await Symbol.insertMany(initial);
    console.log('🔰 Seeded symbols collection');
  }
})
.catch(err => {
  console.error('❌ MongoDB error:', err);
  process.exit(1);
});

// ————————————————————————————————————————————————————————————
// 2. Models
// ————————————————————————————————————————————————————————————
const { Schema, model } = mongoose;

const User = model('User', new Schema({
  fullname: { type: String, unique: true, required: true },
  email:    { type: String, unique: true, required: true },
  password: { type: String, required: true },
}));

const Watchlist = model('Watchlist', new Schema({
  user:   { type: Schema.Types.ObjectId, ref: 'User', required: true },
  symbol: { type: String, required: true },
}));

const Alert = model('Alert', new Schema({
  user:   { type: Schema.Types.ObjectId, ref: 'User', required: true },
  symbol: { type: String, required: true },
  op:     { type: String, enum: ['>=','<=','>','<'], required: true },
  price:  { type: Number, required: true },
  active: { type: Boolean, default: true },
}));

const Symbol = model('Symbol', new Schema({
  code: { type: String, unique: true, required: true }
}));

// ————————————————————————————————————————————————————————————
// 3. Express + JWT + Socket.IO setup
// ————————————————————————————————————————————————————————————
const app = express();
app.use(express.json());
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

async function auth(req, res, next) {
  const h = req.header('Authorization');
  if (!h) return res.status(401).json({ msg: 'No token' });
  const token = h.replace('Bearer ','');
  try {
    const { userId } = jwt.verify(token, process.env.JWT_SECRET);
    const u = await User.findById(userId).select('-password');
    if (!u) throw new Error();
    req.user = u;
    next();
  } catch {
    res.status(401).json({ msg:'Invalid token' });
  }
}

io.on('connection', socket => {
  console.log('✅ Client connected via WebSocket');
  socket.on('disconnect', () => {
    console.log('🔴 Client disconnected');
  });
});

// ————————————————————————————————————————————————————————————
// 4. Yahoo Finance services
// ————————————————————————————————————————————————————————————

// 4.1 getMarketSummary với guard
async function getMarketSummary() {
  const [vn, hnx] = await Promise.all([
    yf.quote('^VNINDEX').catch(() => null),
    yf.quote('^HNXINDEX').catch(() => null),
  ]);

  return {
    indexes: [
      {
        code:'VNINDEX',
        name:'VN-Index',
        value: vn?.regularMarketPrice    ?? null,
        change: vn?.regularMarketChange   ?? null,
        changePercent: vn?.regularMarketChangePercent ?? null
      },
      {
        code:'HNXINDEX',
        name:'HNX-Index',
        value: hnx?.regularMarketPrice    ?? null,
        change: hnx?.regularMarketChange   ?? null,
        changePercent: hnx?.regularMarketChangePercent ?? null
      },
    ],
    timestamp: Date.now(),
  };
}

// 4.2 getQuotes (giữ nguyên)
async function getQuotes(symbols) {
  const data = await Promise.all(
    symbols.map(s => yf.quote(s).catch(e => ({ symbol:s, error:e.message })))
  );
  return data.filter(q => q.symbol && !q.error)
    .map(q => ({
      symbol: q.symbol,
      price:  q.regularMarketPrice,
      change: q.regularMarketChange,
      changePercent: q.regularMarketChangePercent,
      time:   q.regularMarketTime * 1000
    }));
}

// 4.3 getHistory với intraday 60m và daily
async function getHistory(symbol, interval, lookbackDays=30) {
  const now = new Date();

  // Intraday 60m (1 Day)
  if (interval === '60m' || interval === '1h') {
    const period1 = new Date(now.valueOf() - 24*3600*1000);
    const chart   = await yf.chart(symbol, { period1, period2: now, interval:'60m' });
    const r       = chart.chart.result[0];
    const ts      = r.timestamp;
    const q       = r.indicators.quote[0];
    return ts.map((t,i) => ({
      date:   t*1000,
      open:   q.open[i],
      high:   q.high[i],
      low:    q.low[i],
      close:  q.close[i],
      volume: q.volume[i]
    }));
  }

  // Daily historical
  const period1 = new Date(now);
  period1.setDate(period1.getDate() - lookbackDays);
  const hist = await yf.historical(symbol, { period1, period2: now, interval:'1d' });
  return hist.map(d => ({
    date:   d.date.getTime(),
    open:   d.open,
    high:   d.high,
    low:    d.low,
    close:  d.close,
    volume: d.volume
  }));
}

async function getIndexDetail(code, interval) {
  const sym = code.startsWith('^') ? code : `^${code}`;
  return getHistory(sym, interval);
}

// ————————————————————————————————————————————————————————————
// 5. News providers (xml2js non-strict)
// ————————————————————————————————————————————————————————————
const xmlParser = new xml2js.Parser({ strict: false, normalize: true, trim: true });

async function getNewsAPI(symbol, since) {
  if (!process.env.NEWS_API_KEY) return [];
  let url = `https://newsapi.org/v2/everything?q=${encodeURIComponent(symbol)}&sortBy=publishedAt&apiKey=${process.env.NEWS_API_KEY}`;
  if (since) url += `&from=${encodeURIComponent(new Date(since).toISOString())}`;
  const r = await axios.get(url);
  return r.data.articles.map(a => ({
    title:a.title, url:a.url, source:a.source.name, publishedAt:a.publishedAt
  }));
}

async function fetchCafeF(symbol, since) {
  const xml  = (await axios.get('https://s.cafef.vn/rss/1/0/Default.aspx')).data;
  const json = await xmlParser.parseStringPromise(xml);
  return (json.rss.channel[0].item||[])
    .filter(i => i.title[0].includes(symbol) && (!since || new Date(i.pubDate[0])>new Date(since)))
    .map(i => ({
      title:i.title[0], url:i.link[0], source:'CafeF', publishedAt:i.pubDate[0]
    }));
}

async function fetchVnExpress(symbol, since) {
  const xml  = (await axios.get('https://vnexpress.net/rss/tai-chinh.rss')).data;
  const json = await xmlParser.parseStringPromise(xml);
  return (json.rss.channel[0].item||[])
    .filter(i => i.title[0].includes(symbol) && (!since || new Date(i.pubDate[0])>new Date(since)))
    .map(i => ({
      title:i.title[0], url:i.link[0], source:'VnExpress', publishedAt:i.pubDate[0]
    }));
}

// ————————————————————————————————————————————————————————————
// 6. Cron job + emit realtime mỗi phút
// ————————————————————————————————————————————————————————————
const state = {};

cron.schedule('* * * * *', async () => {
  try {
    const symbols = ['AAPL','GOOG'];
    const quotes = await getQuotes(symbols);

    for (let q of quotes) {
      const sym   = q.symbol;
      const since = state[sym]?.lastNewsAt || new Date(0).toISOString();
      const [n1,n2,n3] = await Promise.all([
        getNewsAPI(sym, since),
        fetchCafeF(sym, since),
        fetchVnExpress(sym, since),
      ]);
      const all = [...n1,...n2,...n3]
        .sort((a,b)=>new Date(b.publishedAt)-new Date(a.publishedAt))
        .slice(0,10);

      io.emit('stock_update', {
        symbol:       sym,
        price:        q.price,
        changePercent:q.changePercent,
        news:         all
      });

      state[sym] = {
        price:      q.price,
        lastNewsAt: all[0]?.publishedAt || state[sym]?.lastNewsAt
      };
    }
  } catch(e) {
    console.error(e);
  }
});

// ————————————————————————————————————————————————————————————
// 7. Routes
// ————————————————————————————————————————————————————————————
app.post('/api/signup', async (req,res,next) => {
  try {
    const { fullname,email,password } = req.body;
    const hash = await bcrypt.hash(password,10);
    const u = await User.create({ fullname,email,password:hash });
    const token = jwt.sign({ userId:u._id }, process.env.JWT_SECRET, { expiresIn:'1d' });
    res.json({ userId:u._id, token });
  } catch(e) { next(e); }
});

app.post('/api/login', async (req,res,next) => {
  try {
    const { email,password } = req.body;
    const u = await User.findOne({ email });
    if (!u || !await bcrypt.compare(password,u.password)) {
      return res.status(400).json({ msg:'Invalid credentials' });
    }
    const token = jwt.sign({ userId:u._id }, process.env.JWT_SECRET, { expiresIn:'1d' });
    res.json({ userId:u._id, token });
  } catch(e) { next(e); }
});

app.get('/api/profile', auth, (req,res) => res.json(req.user));

app.get('/api/market-summary', async (req,res,next) => {
  try { res.json(await getMarketSummary()); }
  catch(e) { next(e); }
});

app.get('/api/quote', async (req,res,next) => {
  try {
    const syms = (req.query.symbol||'').split(',').map(s=>s.trim()).filter(Boolean);
    if (!syms.length) return res.status(400).json({ msg:'Missing symbol' });
    res.json({ quotes: await getQuotes(syms) });
  } catch(e) { next(e); }
});

app.get('/api/history', async (req,res,next) => {
  try {
    const { symbol, period = '1m' } = req.query;
    if (!symbol) return res.status(400).json({ msg:'Missing symbol' });

    let intervalArg, lookbackDays;
    if (period === '1d')      { intervalArg='60m'; lookbackDays=1; }
    else if (period === '3m') { intervalArg='1d'; lookbackDays=90; }
    else                      { intervalArg='1d'; lookbackDays=30; }

    const history = await getHistory(symbol.trim(), intervalArg, lookbackDays);
    res.json({ symbol, period, interval: intervalArg, history });
  } catch(e) {
    console.error('Error /api/history:', e.message);
    res.status(400).json({ msg:'Error fetching history', detail:e.message });
  }
});

app.get('/api/index/:indexCode', async (req,res,next) => {
  try {
    const intv = req.query.interval === '1h' ? '60m':'1d';
    const history = await getIndexDetail(req.params.indexCode, intv);
    res.json({ code:req.params.indexCode, interval:intv, history });
  } catch(e) { next(e); }
});

app.get('/api/watchlist', auth, async (req,res,next) => {
  try {
    const items = await Watchlist.find({ user:req.user._id });
    res.json({ userId:req.user._id, symbols: items.map(i=>i.symbol) });
  } catch(e) { next(e); }
});
app.post('/api/watchlist', auth, async(req,res,next) => {
  try {
    await Watchlist.create({ user:req.user._id, symbol:req.body.symbol });
    res.json({ success:true });
  } catch(e) { next(e); }
});
app.delete('/api/watchlist', auth, async(req,res,next) => {
  try {
    await Watchlist.deleteOne({ user:req.user._id, symbol:req.query.symbol });
    res.json({ success:true });
  } catch(e) { next(e); }
});

app.get('/api/alerts', auth, async(req,res,next) => {
  try {
    const alerts = await Alert.find({ user:req.user._id });
    res.json({ alerts });
  } catch(e) { next(e); }
});
app.post('/api/alerts', auth, async(req,res,next) => {
  try {
    const a = await Alert.create({ user:req.user._id, ...req.body });
    res.json({ id:a._id, success:true });
  } catch(e) { next(e); }
});
app.delete('/api/alerts/:id', auth, async(req,res,next) => {
  try {
    await Alert.deleteOne({ _id:req.params.id, user:req.user._id });
    res.json({ success:true });
  } catch(e) { next(e); }
});

app.get('/api/news', async (req,res,next) => {
  try {
    const { symbol, source, limit } = req.query;
    if (!symbol) return res.status(400).json({ msg:'Missing symbol' });
    let news = [];
    switch((source||'newsapi').toLowerCase()){
      case 'cafef':     news = await fetchCafeF(symbol); break;
      case 'vnexpress': news = await fetchVnExpress(symbol); break;
      default:          news = await getNewsAPI(symbol);
    }
    news = news
      .sort((a,b)=>new Date(b.publishedAt)-new Date(a.publishedAt))
      .slice(0, parseInt(limit)||10);
    res.json({ news });
  } catch(e) { next(e); }
});

app.get('/api/symbols', async(req,res,next) => {
  try {
    const q = (req.query.q||'').toUpperCase();
    const filter = q
      ? { code: new RegExp(q.replace(/[.*+?^${}()|[\]\\]/g,'\\$&'), 'i') }
      : {};
    const syms = await Symbol.find(filter).sort('code').limit(50).lean().select('code -_id');
    res.json({ symbols: syms.map(s=>s.code) });
  } catch(e) { next(e); }
});
app.post('/api/symbols', auth, async(req,res,next) => {
  try {
    const { code } = req.body;
    if (!code) return res.status(400).json({ msg:'Missing code' });
    const s = await Symbol.create({ code: code.toUpperCase() });
    res.status(201).json({ code: s.code });
  } catch(e) {
    if (e.code===11000) return res.status(400).json({ msg:'Symbol exists' });
    next(e);
  }
});

// Error handler
app.use((err,req,res,next) => {
  console.error(err.stack||err);
  res.status(500).json({ msg: err.message||'Internal server error' });
});

// ————————————————————————————————————————————————————————————
// 8. Start server
// ————————————————————————————————————————————————————————————
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`🚀 Server on port ${PORT}`));
