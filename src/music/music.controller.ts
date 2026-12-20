import { Body, Controller, Delete, Get, Param, Patch, Post, Query, Req, UseGuards } from '@nestjs/common';
import { JwtGuard } from '../auth/jwt.guard';
import { MusicService } from './music.service';
@Controller('music')
@UseGuards(JwtGuard)
export class MusicController {
  constructor(private service:MusicService){}
  @Get('status') status(@Req() r:any,@Query('all') all?:string){return this.service.status(r.user,all==='1');}
  @Get('library') library(@Req() r:any,@Query('q') q?:string,@Query('source') source?:string,@Query('offset') offset?:string,@Query('limit') limit?:string){return this.service.library(r.user,q,source,offset,limit);}
  @Post('tracks/upload') init(@Req() r:any,@Body() b:any){return this.service.initUpload(r.user,b);}
  @Post('tracks/:id/complete') complete(@Req() r:any,@Param('id') id:string){return this.service.completeUpload(r.user,id);}
  @Patch('tracks/:id') edit(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.editTrack(r.user,id,b);}
  @Get('tracks/:id/preview') preview(@Req() r:any,@Param('id') id:string){return this.service.preview(r.user,id);}
  @Get('playlists') playlists(@Req() r:any){return this.service.playlists(r.user);}
  @Post('playlists') createPlaylist(@Req() r:any,@Body() b:any){return this.service.savePlaylist(r.user,b);}
  @Patch('playlists/:id') editPlaylist(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.savePlaylist(r.user,b,id);}
  @Post('playlists/:id/append') appendPlaylist(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.appendPlaylist(r.user,id,b);}
  @Post('play-at-branches') playAtBranches(@Req() r:any,@Body() b:any){return this.service.playAtBranches(r.user,b);}
  @Delete('playlists/:id') deletePlaylist(@Req() r:any,@Param('id') id:string){return this.service.deletePlaylist(r.user,id);}
  @Post('devices/heartbeat') deviceHeartbeat(@Req() r:any,@Body() b:any){return this.service.deviceHeartbeat(r.user,b);}
  @Get('devices') devices(@Req() r:any){return this.service.devices(r.user);}
  @Patch('devices/:id') renameDevice(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.renameDevice(r.user,id,b);}
  @Post('stores/:id/device') chooseDevice(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.chooseDevice(r.user,id,b);}
  @Patch('stores/:id') configure(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.configure(r.user,id,b);}
  @Post('stores/:id/pair') pair(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.pair(r.user,id,b);}
  @Post('stores/:id/unpair') unpair(@Req() r:any,@Param('id') id:string){return this.service.unpair(r.user,id);}
  @Post('stores/:id/command') command(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.command(r.user,id,b);}
  @Post('stores/:id/tick') tick(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.tick(r.user,id,b);}
  @Post('stores/:id/local') local(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.local(r.user,id,b);}
  @Post('stores/:id/release') release(@Req() r:any,@Param('id') id:string,@Body() b:any){return this.service.release(r.user,id,b);}
}
