import {Controller,Get,Post,Patch,Body,Param,Query,UseGuards} from '@nestjs/common';
import {JwtGuard} from '../auth/jwt.guard';
import {PermissionGuard} from '../auth/guards/permission.guard';
import {RequirePermissions} from '../auth/decorators/require-permissions.decorator';
import {WebsiteInspirationService} from './website-inspiration.service';
const offset=(v?:string)=>Math.max(0,Math.min(100000,Math.floor(Number(v)||0)));
@Controller('website/inspiration')
@UseGuards(JwtGuard,PermissionGuard)
export class WebsiteInspirationAdminController{
 constructor(private s:WebsiteInspirationService){}
 @Get('settings') @RequirePermissions('website.view') settings(){return this.s.appearance();}
 @Post('settings') @RequirePermissions('website.edit') saveSettings(@Body() b:any){return this.s.saveAppearance(b?.config,false);}
 @Post('settings/publish') @RequirePermissions('website.edit','website.publish') publishSettings(@Body() b:any){return this.s.saveAppearance(b?.config,true);}
 @Get('status') @RequirePermissions('website.view') status(){return this.s.status();}
 @Get('r2-status') @RequirePermissions('website.view') socialR2Status(){return this.s.socialR2Status();}
 @Post('r2-repair') @RequirePermissions('website.edit') socialR2Repair(@Body() b:any){return this.s.start('r2Repair',undefined,{reset:b?.reset===true});}
 @Get('coverage') @RequirePermissions('website.view') coverage(@Query('q') q?:string,@Query('offset') o?:string){return this.s.coverage(q||'',offset(o));}
 @Post('index-product') @RequirePermissions('website.edit') indexProduct(@Body() b:any){return this.s.start('indexOne',String(b?.id||''));}
 @Get('products') @RequirePermissions('website.view') products(@Query('q') q?:string){return this.s.searchProducts(q||'');}
 @Get() @RequirePermissions('website.view') list(@Query('offset') o?:string,@Query('limit') l?:string,@Query('filter') f?:string){return this.s.adminList(offset(o),Number(l)||30,f||'ALL');}
 @Post('sync') @RequirePermissions('website.edit') sync(@Body() b:any){return this.s.start(b?.history===true?'history':'sync');}
 @Post('index') @RequirePermissions('website.edit') index(@Body() b:any){return this.s.start(b?.all===true?'indexAll':'index');}
 @Post('analyze') @RequirePermissions('website.edit') analyze(@Body() b:any){return this.s.start(b?.review===true?'reviewAll':b?.all===true?'analyzeAll':'analyze');}
 @Post('run-all') @RequirePermissions('website.edit') runAll(){return this.s.start('all');}
 @Post('errors') @RequirePermissions('website.edit') errors(){return this.s.start('errors');}
 @Post('stop') @RequirePermissions('website.edit') stop(){return this.s.stop();}

 @Get('timeline') @RequirePermissions('website.view') timeline(){return this.s.timeline();}
 @Get('automation') @RequirePermissions('website.view') automation(){return this.s.automation();}
 @Post('automation') @RequirePermissions('website.edit','website.publish') automationSave(@Body() b:any){return this.s.saveAutomation(b);}
 @Post('range') @RequirePermissions('website.edit') range(@Body() b:any){return this.s.start('range',undefined,b);}
 @Get('internal-coverage') @RequirePermissions('website.view') internal(@Query('q') q?:string,@Query('offset') o?:string){return this.s.internalCoverage(q||'',offset(o));}
 @Post('internal-index') @RequirePermissions('website.edit') internalIndex(@Body() b:any){return this.s.start(b?.all===true?'internalAll':'internal');}
 @Post('detect') @RequirePermissions('website.edit') detect(@Body() b:any){return this.s.start(b?.all===true?'detectAll':'detect',undefined,{from:b?.from,to:b?.to,retry:b?.retry===true});}
 @Get('library-count') @RequirePermissions('website.view') libraryCount(@Query('filter') f?:string){return this.s.libraryCount(f||'ALL');}
 @Get('master-search') @RequirePermissions('website.view') masterSearch(@Query('q') q?:string){return this.s.masterSearch(q||'');}
 @Get('master-info') @RequirePermissions('website.view') masterInfo(@Query('id') id?:string){return this.s.masterInfo(id||'');}
 @Post('post-review') @RequirePermissions('website.view') postReview(@Body() b:any){return this.s.postReview(b);}
 @Post('post-convert') @RequirePermissions('website.edit','website.publish','website.image.upload') postConvert(@Body() b:any){return this.s.start('postConvert',undefined,b);}
 @Post('discoveries') @RequirePermissions('website.view') discoveries(@Body() b:any){return this.s.discoveries(b);}
 @Post('draft') @RequirePermissions('website.edit') draft(@Body() b:any){return this.s.createDraft(b);}
 @Post('sample') @RequirePermissions('website.view') sample(@Body() b:any){return this.s.sample(b);}
 @Post('bulk-publish') @RequirePermissions('website.edit','website.publish') bulk(@Body() b:any){return this.s.start('bulkPublish',undefined,b);}
 @Post('bulk-hide') @RequirePermissions('website.edit','website.publish') hide(@Body() b:any){return this.s.start('bulkHide',undefined,b);}
 @Get(':id/internal-post-info') @RequirePermissions('website.view') internalPostInfo(@Param('id') id:string){return this.s.internalPostInfo(id);}
 @Post(':id/confirm-internal') @RequirePermissions('website.edit') confirmInternal(@Param('id') id:string,@Body() b:any){return this.s.confirmInternalPhoto(id,String(b?.productId||''),String(b?.colorKey||''),String(b?.scope||'photo'));}
 @Patch(':id') @RequirePermissions('website.edit','website.publish') approve(@Param('id') id:string,@Body() b:any){return this.s.approve(id,b?.ids,b?.visible);}
 @Post(':id/retry') @RequirePermissions('website.edit') retry(@Param('id') id:string){return this.s.retry(id);}
}
@Controller('storefront/inspiration')
export class WebsiteInspirationPublicController{
 constructor(private s:WebsiteInspirationService){}
 @Get('posts') posts(@Query('offset') o?:string,@Query('market') m?:string){return this.s.publicPosts(offset(o),m==='INTERNATIONAL'?'INTERNATIONAL':'VN');}
 @Get('settings') settings(){return this.s.appearance(true);}
 @Get() list(@Query('offset') o?:string,@Query('market') m?:string){return this.s.publicList(offset(o),m==='INTERNATIONAL'?'INTERNATIONAL':'VN');}
}
