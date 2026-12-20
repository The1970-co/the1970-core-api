import { Module } from '@nestjs/common';
import { AuthModule } from '../auth/auth.module';
import { MusicController } from './music.controller';
import { MusicService } from './music.service';
import { MusicStorage } from './music.storage';
@Module({imports:[AuthModule],controllers:[MusicController],providers:[MusicService,MusicStorage]})
export class MusicModule {}
