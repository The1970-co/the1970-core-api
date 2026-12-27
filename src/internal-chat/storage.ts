import {
  BadRequestException,
  ServiceUnavailableException,
  Injectable,
  StreamableFile,
} from "@nestjs/common";
import {
  S3Client,
  PutObjectCommand,
  GetObjectCommand,
  DeleteObjectCommand,
} from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { randomUUID } from "node:crypto";
@Injectable()
export class ChatStorage {
  private client?: S3Client;
  private config() {
    const env = (name: string) => process.env[name]?.trim() || "";
    const id = env("R2_CHAT_ACCOUNT_ID") || env("R2_ACCOUNT_ID");
    const dedicated = !!(
      env("R2_CHAT_ACCESS_KEY_ID") || env("R2_CHAT_SECRET_ACCESS_KEY")
    );
    const prefix = dedicated ? "R2_CHAT_" : "R2_";
    const accessKeyId = env(prefix + "ACCESS_KEY_ID"),
      secretAccessKey = env(prefix + "SECRET_ACCESS_KEY"),
      Bucket = env("R2_CHAT_BUCKET");
    if (!id || !/^[a-zA-Z0-9-]+$/.test(id))
      throw new ServiceUnavailableException(
        "Kiểm tra R2_ACCOUNT_ID. Chỉ nhập mã tài khoản Cloudflare.",
      );
    if (
      !Bucket ||
      Bucket === env("R2_MUSIC_BUCKET") ||
      !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(Bucket)
    )
      throw new ServiceUnavailableException(
        "Kiểm tra R2_CHAT_BUCKET. Dùng tên bucket riêng tư của chat.",
      );
    if (!accessKeyId || !secretAccessKey)
      throw new ServiceUnavailableException(
        "Thiếu cặp khóa " +
          prefix +
          "ACCESS_KEY_ID và " +
          prefix +
          "SECRET_ACCESS_KEY.",
      );
    const s = (this.client ??= new S3Client({
      region: "auto",
      forcePathStyle: true,
      maxAttempts: 2,
      responseChecksumValidation: "WHEN_REQUIRED",
      endpoint: "https://" + id + ".r2.cloudflarestorage.com",
      credentials: { accessKeyId, secretAccessKey },
      requestChecksumCalculation: "WHEN_REQUIRED",
    }));
    return { s, Bucket };
  }
  private failure(error: unknown, op: string): never {
    const e = error as {
      name?: string;
      code?: string;
      $metadata?: { httpStatusCode?: number };
    };
    const code = String(e?.code || e?.name || "Unknown")
      .replace(/[^A-Za-z0-9_-]/g, "")
      .slice(0, 48);
    const status = e?.$metadata?.httpStatusCode;
    const trace = randomUUID().slice(0, 8);
    console.error("CHAT_R2", trace, op, code, status || 0);
    const reason =
      code === "NoSuchBucket" || status === 404
        ? "Kiểm tra tên bucket và tài khoản R2."
        : code === "SignatureDoesNotMatch" ||
            code === "InvalidAccessKeyId" ||
            status === 401
          ? "Kiểm tra cặp khóa S3 của R2."
          : status === 403 || code === "AccessDenied"
            ? "Kiểm tra quyền Object Read & Write trên bucket chat."
            : status === 413
              ? "Ảnh quá lớn. Hãy giảm dung lượng."
              : "Kiểm tra kết nối và cấu hình R2.";
    throw new ServiceUnavailableException(
      "R2 không " +
        op +
        " được tệp. " +
        reason +
        " [" +
        code +
        " · " +
        trace +
        "]",
    );
  }
  async probe() {
    const { s, Bucket } = this.config();
    const buffer = Buffer.from(randomUUID());
    const { fileKey } = await this.put({ originalname: "probe.pdf", buffer });
    try {
      const response = await s.send(
        new GetObjectCommand({ Bucket, Key: fileKey }),
      );
      const bytes = await response.Body?.transformToByteArray();
      if (!bytes || !buffer.equals(Buffer.from(bytes))) throw new Error("read");
    } catch (e) {
      this.failure(e, "đọc");
    } finally {
      try {
        await this.remove(fileKey);
      } catch (e) {
        this.failure(e, "xóa");
      }
    }
    return { ok: true };
  }
  async put(f: { originalname: string; buffer: Buffer }) {
    const filename = f.originalname.replace(/[\\/\x00-\x1f]/g, "_").slice(-160);
    if (!Buffer.isBuffer(f.buffer))
      throw new BadRequestException("Không đọc được tệp gửi lên.");
    if (
      !f.buffer.length ||
      !/[.](png|jpe?g|webp|pdf|xlsx?|docx|mp4|mov|webm|m4a|mp3)$/i.test(
        filename,
      )
    )
      throw new BadRequestException("Định dạng không hỗ trợ hoặc file trống.");
    const { s, Bucket } = this.config(),
      fileKey = "chat/" + randomUUID();
    try {
      await s.send(
        new PutObjectCommand({
          Bucket,
          Key: fileKey,
          Body: f.buffer,
          ContentLength: f.buffer.length,
          ContentType: "application/octet-stream",
          ContentDisposition:
            "attachment; filename*=UTF-8''" +
            encodeURIComponent(filename).replace(/'/g, "%27"),
          CacheControl: "private, no-store",
        }),
      );
    } catch (e) {
      this.failure(e, "ghi");
    }
    return { fileKey, filename };
  }
  async streamPhoto(Key: string) {
    const { s, Bucket } = this.config();
    try {
      const { Body, ContentLength } = await s.send(
        new GetObjectCommand({ Bucket, Key }),
      );
      if (!Body || !("pipe" in Body)) throw new Error("Empty response");
      return new StreamableFile(Body, {
        type: "application/octet-stream",
        disposition: 'attachment; filename="photo"',
        length: ContentLength,
      });
    } catch (e) {
      this.failure(e, "đọc");
    }
  }
  async remove(Key: string) {
    const { s, Bucket } = this.config();
    await s.send(new DeleteObjectCommand({ Bucket, Key }));
  }
  url(Key: string, filename?: string | null) {
    const types: Record<string, string> = {
      jpg: "image/jpeg",
      jpeg: "image/jpeg",
      png: "image/png",
      webp: "image/webp",
      mp3: "audio/mpeg",
      m4a: "audio/mp4",
      webm: "audio/webm",
      mp4: "video/mp4",
    };
    const ext = filename?.split(".").pop()?.toLowerCase() || "";
    const mime = Object.hasOwn(types, ext) ? types[ext] : null;

    const { s, Bucket } = this.config();
    return getSignedUrl(
      s,
      new GetObjectCommand({
        Bucket,
        Key,
        ...(mime
          ? { ResponseContentType: mime, ResponseContentDisposition: "inline" }
          : {}),
      }),
      {
        expiresIn: mime ? 600 : 60,
      },
    );
  }
}
