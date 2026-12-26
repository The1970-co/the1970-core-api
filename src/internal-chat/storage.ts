import {
  BadRequestException,
  ServiceUnavailableException,
  Injectable,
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
    const {
      R2_ACCOUNT_ID: id,
      R2_ACCESS_KEY_ID: accessKeyId,
      R2_SECRET_ACCESS_KEY: secretAccessKey,
      R2_CHAT_BUCKET: Bucket,
    } = process.env;
    if (
      !id ||
      !accessKeyId ||
      !secretAccessKey ||
      !Bucket ||
      Bucket === process.env.R2_MUSIC_BUCKET
    )
      throw new ServiceUnavailableException(
        "Cần cấu hình bucket R2 riêng tư cho chat.",
      );
    const s = (this.client ??= new S3Client({
      region: "auto",
      endpoint: "https://" + id + ".r2.cloudflarestorage.com",
      credentials: { accessKeyId, secretAccessKey },
      requestChecksumCalculation: "WHEN_REQUIRED",
    }));
    return { s, Bucket };
  }
  async put(f: { originalname: string; buffer: Buffer }) {
    const filename = f.originalname.replace(/[\\/\x00-\x1f]/g, "_").slice(-160);
    if (
      !f.buffer.length ||
      !/[.](png|jpe?g|webp|pdf|xlsx?|docx|mp4|mov|webm|m4a|mp3)$/i.test(
        filename,
      )
    )
      throw new BadRequestException("Định dạng không hỗ trợ hoặc file trống.");
    const { s, Bucket } = this.config(),
      fileKey = "chat/" + randomUUID();
    await s.send(
      new PutObjectCommand({
        Bucket,
        Key: fileKey,
        Body: f.buffer,
        ContentType: "application/octet-stream",
        ContentDisposition:
          "attachment; filename*=UTF-8''" +
          encodeURIComponent(filename).replace(/'/g, "%27"),
        CacheControl: "private, no-store",
      }),
    );
    return { fileKey, filename };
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
