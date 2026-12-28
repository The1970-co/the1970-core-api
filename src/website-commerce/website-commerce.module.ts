import { PayPalSandboxService } from "./paypal-sandbox.service";
import { PayPalSandboxController } from "./paypal-sandbox.controller";
import { CustomerJwtGuard } from "../storefront/customer-jwt.guard";
import { PayosService } from "./payos.service";
import { Module } from "@nestjs/common";
import { PrismaModule } from "../prisma/prisma.module";
import { WebsiteSettingsModule } from "../website-settings/website-settings.module";
import { ShipmentModule } from "../shipment/shipment.module";
import { WebsiteCommerceController } from "./website-commerce.controller";
import { WebsiteCommerceService } from "./website-commerce.service";

@Module({
  imports: [PrismaModule, WebsiteSettingsModule, ShipmentModule],
  controllers: [WebsiteCommerceController, PayPalSandboxController],
  providers: [WebsiteCommerceService, CustomerJwtGuard, PayosService, PayPalSandboxService],
})
export class WebsiteCommerceModule {}
