import {Module} from '@nestjs/common';
import {PrismaModule} from '../prisma/prisma.module';
import {WebsiteCatalogModule} from '../website-catalog/website-catalog.module';
import {WebsiteInspirationService} from './website-inspiration.service';
import {WebsiteInspirationAdminController,WebsiteInspirationPublicController} from './website-inspiration.controller';
@Module({imports:[PrismaModule,WebsiteCatalogModule],providers:[WebsiteInspirationService],controllers:[WebsiteInspirationAdminController,WebsiteInspirationPublicController]})
export class WebsiteInspirationModule{}
