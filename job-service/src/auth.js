const jwt = require("jsonwebtoken");

function signToken(user) {
  const secret = process.env.JWT_SECRET;
  if (!secret || secret.length < 32) {
    throw new Error("JWT_SECRET must be set to a random secret of at least 32 characters");
  }
  return jwt.sign({ sub: user.id, email: user.email }, secret, {
    expiresIn: process.env.JWT_EXPIRES_IN || "12h",
    issuer: "distributed-job-platform"
  });
}

function verifyToken(token) {
  const secret = process.env.JWT_SECRET;
  if (!secret || secret.length < 32) throw new Error("JWT_SECRET is not configured securely");
  const decoded = jwt.verify(token, secret, { issuer: "distributed-job-platform", algorithms: ["HS256"] });
  return { id: decoded.sub, email: decoded.email };
}

function requireAuth(req, res, next) {
  const header = req.get("authorization") || "";
  const match = header.match(/^Bearer\s+(.+)$/i);
  if (!match) return res.status(401).json({ error: "Authentication required", requestId: req.requestId });

  try {
    req.user = verifyToken(match[1]);
    next();
  } catch (_error) {
    return res.status(401).json({ error: "Invalid or expired token", requestId: req.requestId });
  }
}

module.exports = { signToken, requireAuth, verifyToken };
