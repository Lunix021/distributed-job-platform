const path = require("path");
const fs = require("fs");

const STORAGE_ROOT = process.env.STORAGE_DIR
  ? path.resolve(process.env.STORAGE_DIR)
  : path.resolve(__dirname, "../storage");

const DIRS = {
  uploads: path.join(STORAGE_ROOT, "uploads"),
  processed: path.join(STORAGE_ROOT, "processed"),
  reports: path.join(STORAGE_ROOT, "reports")
};

function ensureDirs() {
  for (const dir of Object.values(DIRS)) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

function resolveSafe(relativeKey) {
  if (!relativeKey || typeof relativeKey !== "string") {
    throw new Error("Invalid file key");
  }
  // Strip leading slashes to prevent absolute path override
  const normalizedKey = relativeKey.replace(/^[/\\]+/, "").trim();
  const fullPath = path.resolve(STORAGE_ROOT, normalizedKey);

  // Strict path traversal guard
  if (!fullPath.startsWith(STORAGE_ROOT + path.sep)) {
    throw new Error("Access denied: path traversal detected");
  }
  return fullPath;
}

async function ensureDemoImage(sharp) {
  ensureDirs();
  const demoPath = path.join(DIRS.uploads, "demo.png");
  if (!fs.existsSync(demoPath)) {
    const svgOverlay = Buffer.from(`
      <svg width="800" height="600" xmlns="http://www.w3.org/2000/svg">
        <defs>
          <linearGradient id="grad" x1="0%" y1="0%" x2="100%" y2="100%">
            <stop offset="0%" style="stop-color:#312e81;stop-opacity:1" />
            <stop offset="100%" style="stop-color:#4338ca;stop-opacity:1" />
          </linearGradient>
        </defs>
        <rect width="100%" height="100%" fill="url(#grad)"/>
        <circle cx="400" cy="240" r="110" fill="#6366f1" opacity="0.9"/>
        <text x="50%" y="250" font-family="Arial, sans-serif" font-size="44" font-weight="bold" fill="#ffffff" text-anchor="middle">⚡ TaskFlow</text>
        <text x="50%" y="430" font-family="Arial, sans-serif" font-size="30" font-weight="bold" fill="#ffffff" text-anchor="middle">Distributed Processing Demo</text>
        <text x="50%" y="475" font-family="Arial, sans-serif" font-size="18" fill="#c7d2fe" text-anchor="middle">High-throughput · Reliable · Fenced Workers</text>
      </svg>
    `);
    await sharp(svgOverlay).png().toFile(demoPath);
  }
}

function isOwnedUpload(key, userId) {
  return typeof key === "string" && key.startsWith(`uploads/${userId}-`) &&
    /^uploads\/[0-9a-f-]{36}-[0-9a-f-]{36}\.(?:jpe?g|png|webp|gif)$/.test(key);
}

module.exports = {
  isOwnedUpload,
  DIRS,
  ensureDirs,
  resolveSafe,
  ensureDemoImage
};
