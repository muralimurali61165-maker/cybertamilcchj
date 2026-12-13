'use strict';
/* Vercel serverless entry point. All /api/*, /p/* (landing pages) and /health
   requests are rewritten here by vercel.json. Static dashboard files are
   served from /public by Vercel's CDN. */
const { handler } = require('../server.js');
module.exports = handler;
