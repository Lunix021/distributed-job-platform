const { z } = require("zod");

const resizeImageSchema = z.object({
  imageKey: z.string().min(1).max(500),
  operation: z.literal("resize"),
  width: z.number().int().min(1).max(10000),
  height: z.number().int().min(1).max(10000)
}).strict();

const compressImageSchema = z.object({
  imageKey: z.string().min(1).max(500),
  operation: z.literal("compress"),
  quality: z.number().int().min(1).max(100).default(80)
}).strict();

const payloadSchemas = {
  image_processing: z.discriminatedUnion("operation", [resizeImageSchema, compressImageSchema]),
  email: z.object({
    to: z.string().email().max(254),
    subject: z.string().min(1).max(200),
    message: z.string().min(1).max(10000)
  }).strict(),
  report_generation: z.object({
    reportType: z.enum(["daily", "weekly", "monthly"]),
    from: z.string().date(),
    to: z.string().date()
  }).strict().refine(({ from, to }) => from <= to, "End date must be on or after start date")
};

const createJobSchema = z.object({
  type: z.enum(["image_processing", "email", "report_generation"]),
  priority: z.enum(["low", "medium", "high"]).default("medium"),
  payload: z.record(z.string(), z.unknown())
}).strict();

const registerSchema = z.object({
  name: z.string().trim().min(1).max(100),
  email: z.string().trim().email().max(254).transform((v) => v.toLowerCase()),
  password: z.string().min(8).max(72).refine(value => Buffer.byteLength(value) <= 72, "Password must be at most 72 bytes")
}).strict();

const loginSchema = z.object({
  email: z.string().trim().email().max(254).transform((v) => v.toLowerCase()),
  password: z.string().min(1).max(72)
}).strict();

function validateCreateJob(input) {
  const outer = createJobSchema.safeParse(input);
  if (!outer.success) return { success: false, issues: outer.error.issues };
  const payloadResult = payloadSchemas[outer.data.type].safeParse(outer.data.payload);
  if (!payloadResult.success) return { success: false, issues: payloadResult.error.issues };
  return { success: true, data: { ...outer.data, payload: payloadResult.data } };
}

module.exports = { validateCreateJob, registerSchema, loginSchema };
