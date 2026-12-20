-- Không backfill COD hiện tại thành COD gốc: có thể HVC đã sửa trước migration.
ALTER TABLE "Shipment"
  ADD COLUMN "originalCodAmount" DECIMAL(14,2),
  ADD COLUMN "originalCodCapturedAt" TIMESTAMP(3),
  ADD COLUMN "originalCodTrackingCode" TEXT;
ALTER TABLE "GhnCodReconciliationRow"
  ADD COLUMN "systemCodAmountSnapshot" DECIMAL(14,2),
  ADD COLUMN "shipmentCodAmountSnapshot" DECIMAL(14,2),
  ADD COLUMN "codReferenceSource" TEXT;

-- Bắt COD khi vận đơn có mã lần đầu, bao gồm mọi đường tạo Shipment
-- (API, upsert, import). Đồng bộ tracking/COD sau đó không ghi đè snapshot.
CREATE FUNCTION the1970_capture_shipment_original_cod() RETURNS trigger AS $$
DECLARE should_capture boolean := false;
BEGIN
  IF TG_OP = 'INSERT' THEN
    should_capture := true;
  ELSE
    -- Giữ snapshot cũ nếu vẫn là cùng vận đơn, kể cả khi sync thay metadata.
    NEW."originalCodAmount" := OLD."originalCodAmount";
    NEW."originalCodCapturedAt" := OLD."originalCodCapturedAt";
    NEW."originalCodTrackingCode" := OLD."originalCodTrackingCode";
    IF NULLIF(BTRIM(NEW."trackingCode"), '') IS NOT NULL
      AND UPPER(BTRIM(NEW."trackingCode")) IS DISTINCT FROM UPPER(BTRIM(COALESCE(OLD."trackingCode", ''))) THEN
      -- Mã thực thay thế mã tạm là một lần ghi nhận mới.
      should_capture := true;
      NEW."originalCodAmount" := NULL;
      NEW."originalCodCapturedAt" := NULL;
      NEW."originalCodTrackingCode" := NULL;
    ELSIF OLD."originalCodAmount" IS NULL AND OLD."codAmount" IS NULL
      AND OLD."originalCodTrackingCode" IS NOT NULL THEN
      -- Chỉ cho phép điền muộn nếu đã đánh dấu vận đơn mới sau migration.
      should_capture := true;
    END IF;
  END IF;
  IF should_capture AND NULLIF(BTRIM(NEW."trackingCode"), '') IS NOT NULL THEN
    NEW."originalCodTrackingCode" := NEW."trackingCode";
    IF NEW."codAmount" IS NOT NULL AND NEW."codAmount" >= 0 THEN
      NEW."originalCodAmount" := NEW."codAmount";
      NEW."originalCodCapturedAt" := CURRENT_TIMESTAMP;
    END IF;
  END IF;
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER the1970_shipment_original_cod
BEFORE INSERT OR UPDATE OF "trackingCode", "codAmount" ON "Shipment"
FOR EACH ROW EXECUTE FUNCTION the1970_capture_shipment_original_cod();
