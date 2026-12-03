import { Module } from "@nestjs/common";
import { PrismaModule } from "../prisma/prisma.module";
import { WebsiteCatalogController } from "./website-catalog.controller";
import { WebsiteCatalogService } from "./website-catalog.service";
import { WebsiteSizeTemplatesController } from "./website-size-templates.controller";
import { WebsiteCollectionOrderAdminController, WebsiteCollectionOrderPublicController } from "./website-collection-order.controller";

@Module({
  imports: [PrismaModule],
  controllers: [WebsiteCatalogController, WebsiteSizeTemplatesController, WebsiteCollectionOrderAdminController, WebsiteCollectionOrderPublicController],
  providers: [WebsiteCatalogService],
  exports: [WebsiteCatalogService],
})
export class WebsiteCatalogModule {}
