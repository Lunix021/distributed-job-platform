const express = require("express");
const multer = require("multer");
const path = require("path");
const fs = require("fs");
const sharp = require("sharp");
const crypto = require("crypto");
const storage = require("../../shared/storage");
const { requireAuth } = require("./auth");

const router = express.Router();
storage.ensureDirs();

// 1. Strict Multer Storage & Validation
const uploadStorage = multer.diskStorage({
  destination: (_req, _file, cb) => {
    storage.ensureDirs();
    cb(null, storage.DIRS.uploads);
  },
  filename: (req, file, cb) => {
    const ext = path.extname(file.originalname).toLowerCase();
    cb(null, `${req.user.id}-${crypto.randomUUID()}${ext}`);
  }
});

const allowedMimes = new Set(["image/jpeg", "image/png", "image/webp", "image/gif"]);
const allowedExts = new Set([".jpg", ".jpeg", ".png", ".webp", ".gif"]);

const upload = multer({
  storage: uploadStorage,
  limits: {
    fileSize: 15 * 1024 * 1024,
    files: 1,
    fields: 0,
    parts: 2
  },
  fileFilter: (_req, file, cb) => {
    const ext = path.extname(file.originalname).toLowerCase();
    if (!allowedExts.has(ext) || !allowedMimes.has(file.mimetype)) {
      return cb(new Error("Invalid file type. Allowed formats: PNG, JPEG, WebP, GIF."));
    }
    cb(null, true);
  }
});

// Helper for MIME lookup
function getMimeType(filePath) {
  const ext = path.extname(filePath).toLowerCase();
  switch (ext) {
    case ".png": return "image/png";
    case ".jpg":
    case ".jpeg": return "image/jpeg";
    case ".webp": return "image/webp";
    case ".gif": return "image/gif";
    case ".csv": return "text/csv; charset=utf-8";
    case ".json": return "application/json";
    case ".pdf": return "application/pdf";
    default: return "application/octet-stream";
  }
}

// POST /files/upload - Upload file for processing
router.post("/upload", requireAuth, (req, res) => {
  upload.single("file")(req, res, async (err) => {
    if (err) {
      if (err.code === "LIMIT_FILE_SIZE") {
        return res.status(400).json({ error: "File exceeds 15MB size limit", requestId: req.requestId });
      }
      return res.status(400).json({ error: "Invalid or unsupported image upload", requestId: req.requestId });
    }

    if (!req.file) {
      return res.status(400).json({ error: "No file uploaded in 'file' field", requestId: req.requestId });
    }

    try {
      const metadata = await sharp(req.file.path, { limitInputPixels: 25_000_000 }).metadata();
      if (getMimeType(req.file.path) !== `image/${metadata.format}` ||
          metadata.width * metadata.height > 25_000_000) {
        throw new Error("Invalid image format or dimensions");
      }
    } catch {
      await fs.promises.unlink(req.file.path).catch(() => {});
      return res.status(400).json({ error: "Invalid image content or dimensions" });
    }

    const relativeKey = `uploads/${req.file.filename}`;
    res.status(201).json({
      success: true,
      fileKey: relativeKey,
      originalName: req.file.originalname,
      sizeBytes: req.file.size,
      mimeType: req.file.mimetype,
      viewUrl: `/api/files/view?key=${encodeURIComponent(relativeKey)}`,
      downloadUrl: `/api/files/download?key=${encodeURIComponent(relativeKey)}`
    });
  });
});

const FILE_KEY = /^(uploads|processed|reports)\/[a-zA-Z0-9._-]+$/;
const JOB_ARTIFACT = /^(?:processed\/|reports\/report-)([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})[-.]/;

function sendArtifact(attachment) {
  return async (req, res, next) => {
    const key = req.query.key;
    if (typeof key !== "string" || !FILE_KEY.test(key) || key.includes("..")) {
      return res.status(400).json({ error: "Invalid file key" });
    }

    try {
      if (key !== "uploads/demo.png" && !storage.isOwnedUpload(key, req.user.id)) {
        const match = JOB_ARTIFACT.exec(key);
        if (!match) return res.status(404).json({ error: "File not found" });
        const { rows } = await req.app.locals.pool.query(
          "SELECT result FROM jobs WHERE id = $1 AND user_id = $2 AND status = 'completed'",
          [match[1], req.user.id]
        );
        const result = rows[0]?.result;
        const approvedImage = result?.outputKey === key &&
          (storage.isOwnedUpload(result.inputKey, req.user.id) || result.inputKey === "uploads/demo.png");
        if (!approvedImage && !(result?.ownerScoped === true && result.reportKey === key)) {
          return res.status(404).json({ error: "File not found" });
        }
      }

      const file = storage.resolveSafe(key);
      const stat = await fs.promises.lstat(file).catch(error => {
        if (error.code !== "ENOENT") throw error;
        return null;
      });
      if (!stat?.isFile()) return res.status(404).json({ error: "File not found" });
      res.setHeader("Content-Type", getMimeType(file));
      res.setHeader("Content-Disposition", attachment ? `attachment; filename="${path.basename(file)}"` : "inline");
      res.setHeader("Cache-Control", "private, no-store");
      res.sendFile(file, { cacheControl: false }, next);
    } catch (error) {
      next(error);
    }
  };
}

router.get("/view", requireAuth, sendArtifact(false));
router.get("/download", requireAuth, sendArtifact(true));

module.exports = router;
