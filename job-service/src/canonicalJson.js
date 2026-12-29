const crypto = require("crypto");

/**
 * Deterministically sorts object keys recursively.
 * Arrays preserve their element order, with nested objects sorted.
 */
function canonicalize(obj) {
  if (obj === null || typeof obj !== "object") {
    return obj;
  }
  if (Array.isArray(obj)) {
    return obj.map(canonicalize);
  }
  return Object.keys(obj)
    .sort()
    .reduce((acc, key) => {
      acc[key] = canonicalize(obj[key]);
      return acc;
    }, {});
}

/**
 * Computes a SHA-256 hash of the canonical request parameters.
 * Scrambled keys produce an identical fingerprint.
 */
function computeFingerprint(type, priority, payload) {
  const normalized = JSON.stringify({
    type,
    priority,
    payload: canonicalize(payload)
  });
  return crypto.createHash("sha256").update(normalized).digest("hex");
}

module.exports = {
  canonicalize,
  computeFingerprint
};
