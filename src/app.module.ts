import { UsMarketModule } from "./us-market/us-market.module";
import { Module } from "@nestjs/common";
import { WorkScheduleModule } from "./work-schedule/work-schedule.module";
import { PrismaModule } from "./prisma/prisma.module";
import { AuthModule } from "./auth/auth.module";
import { ProductModule } from "./product/product.module";
import { OrderModule } from "./order/order.module";
import { ShipmentModule } from "./shipment/shipment.module";
import { CustomerModule } from "./customer/customer.module";
import { StocktakeModule } from "./stocktake/stocktake.module";
import { StaffModule } from "./staff/staff.module";
import { InventoryModule } from "./inventory/inventory.module";
import { BranchesModule } from "./branches/branches.module";
import { ImportsModule } from "./imports/imports.module";
import { CategoriesModule } from './categories/categories.module';
import { AddressModule } from "./address/address.module";
import { SuppliersModule } from './suppliers/suppliers.module';
import { PurchaseReceiptsModule } from './purchase-receipts/purchase-receipts.module';
import { StockTransferModule } from './stock-transfer/stock-transfer.module';
import { AuthTotpModule } from "./auth-totp/auth-totp.module";
import { ShippingAddressesModule } from "./shipping-addresses/shipping-addresses.module";
import { MobileModule } from "./mobile/mobile.module";
import { PartialDeliveryModule } from "./partial-delivery/partial-delivery.module";
import { BranchNotificationsModule } from "./notifications/branch-notifications.module";
import { PaymentSourcesModule } from "./payment-sources/payment-sources.module";
import { ScheduleModule } from "@nestjs/schedule";
import { FinanceModule } from "./finance/finance.module";
import { StocktakeSessionModule } from "./stocktake-session/stocktake-session.module";
import { WarehouseMapModule } from "./warehouse-map/warehouse-map.module";
import { StocktakeAreaModule } from "./stocktake-area/stocktake-area.module";
import { ReturnsModule } from "./returns/returns.module";
import { DashboardModule } from './dashboard/dashboard.module';
import { PromotionsModule } from './promotions/promotions.module';
import { SupplierPaymentsModule } from './supplier-payments/supplier-payments.module';
import { RbacSnapshotsModule } from "./rbac-snapshots/rbac-snapshots.module";
import { PayrollModule } from "./payroll/payroll.module";
import { OmniInboxModule } from "./omni-inbox/omni-inbox.module";
import { MobilePushModule } from "./mobile-push/mobile-push.module";
import { FinancialReportModule } from "./reports/financial-report.module";
import { SampleFabricModule } from "./sample-fabric/sample-fabric.module";
import { StorefrontModule } from "./storefront/storefront.module";
import { WebsiteCatalogModule } from "./website-catalog/website-catalog.module";
import { WebsiteHomepageModule } from "./website-homepage/website-homepage.module"; 
import { WebsiteNavigationModule } from "./website-navigation/website-navigation.module";
import { WebsiteSettingsModule } from "./website-settings/website-settings.module";
import { WebsiteCommerceModule } from "./website-commerce/website-commerce.module";
import { BusinessReportModule } from "./business-report/business-report.module";
import { WebsiteInspirationModule } from './website-inspiration/website-inspiration.module';

import { MusicModule } from "./music/music.module";

import { InternalChatModule } from "./internal-chat/internal-chat.module";

@Module({
  imports: [
    PrismaModule,
    WorkScheduleModule,
    InternalChatModule,
    MusicModule,
    AuthModule,
    ProductModule,
    OrderModule,
    ShipmentModule,
    CustomerModule,
    StocktakeModule,
    StaffModule,
    InventoryModule,
    BranchesModule,
    ImportsModule,
    CategoriesModule,
    AddressModule,
    SuppliersModule,
    PurchaseReceiptsModule,
    StockTransferModule,
    AuthTotpModule,
    ShippingAddressesModule,
    MobileModule,
    PartialDeliveryModule,
    BranchNotificationsModule,
    PaymentSourcesModule,
    ScheduleModule.forRoot(),
    FinanceModule,
    StocktakeSessionModule,
    WarehouseMapModule,
    StocktakeAreaModule,
    ReturnsModule,
    DashboardModule,
    PromotionsModule,
    SupplierPaymentsModule,
    RbacSnapshotsModule,
    PayrollModule,
    OmniInboxModule,
    MobilePushModule,
    FinancialReportModule,
    SampleFabricModule,
    StorefrontModule,
    WebsiteCatalogModule,
    WebsiteHomepageModule,
    WebsiteNavigationModule,
    WebsiteSettingsModule,
    WebsiteCommerceModule,
    UsMarketModule,
    BusinessReportModule,
    WebsiteInspirationModule,
  ],
})
export class AppModule {}