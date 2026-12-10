import {normalizeFont,fontFamily} from "./font-library";
// Shared contract for Hero panel. Keep copies in API, Operations and storefront identical.
export type HeroBlock = {id:string; title:string; imageUrl:string; link:string; collectionSlug:string; ratio:string; span:number; newRow:boolean; enabled:boolean; action:"DEFAULT"|"LINK"|"EXPLORE"; mobileAction?:"DEFAULT"|"LINK"|"EXPLORE"; railScale?:number; mobileRatio?:string; mobileSpan?:number; mobileNewRow?:"DEFAULT"|"YES"|"NO"};
export type HeroPanelConfig = {enabled:boolean; desktopLayout?:"GRID"|"BAND"|"RAIL"|"MIXED"; bandImageUrl?:string; bandShade?:number; railWidth?:number; mode:"BLOCKS"|"PINTEREST"|"SOCIAL"; socialHeight?:number; socialContent?:boolean; socialDate?:boolean; socialShop?:boolean; background:"TRANSPARENT"|"THEME"|"WHITE"|"CUSTOM"; color:string; opacity:number; textColor:string; width:number; position:"TOP"|"CENTER"|"BOTTOM"; inset:number; gap:number; padding:number; radius:number; imageRadius:number; fontSize:number; typographyMode:"EDITORIAL"|"CUSTOM"; titleFont:string; titleFontWeight:number; titleLineHeight:number; subtitleFont:string; subtitleFontSize:number; textAlign:"LEFT"|"CENTER"|"RIGHT"; titleCase:"ORIGINAL"|"UPPERCASE"; columns:number; productColumns:number; initialCount:number; defaultBlockId:string; showName:boolean; showPrice:boolean; mobileEnabled:boolean; mobileColumns:number; mobileProductColumns:number; mobileHeight:number; mobileAction:"DEFAULT"|"LINK"|"EXPLORE"; mobileAutoOpen:boolean; mobilePanelWidth:number; mobileCategoryWidth:number; mobileGap:number; mobilePadding:number; mobileLabelSize:number; productNameSize:number; mobileProductNameSize:number; mobileResultsTitleSize:number; mobileCardWidth:number; mobileTopGap:number; mobileBottomGap:number; mobileCenter:boolean; headingVi:string; headingEn:string; footerVi:string; footerEn:string; headingFont:string; headingSize:number; headingMobileSize:number; headingColor:string; headingGap:number; headingTopGap:number; headingTracking:number; footerTracking:number; labelFont:string; labelColor:string; labelTracking:number; labelSize:number; footerGap:number; footerSize:number; labelTopGap:number; labelBottomGap:number; showDots:boolean; hoverBorder:boolean; hoverColor:string; hoverWidth:number; blocks:HeroBlock[]};
const record=(v:unknown):Record<string,unknown>=>v && typeof v==="object" && !Array.isArray(v)?v as Record<string,unknown>:{};
const str=(v:unknown,max=500)=>typeof v==="string"?v.trim().slice(0,max):"";
function num(v:unknown, fallback:number,min:number,max:number){ const n=typeof v==="number" || (typeof v==="string"&&v.trim())?Number(v):NaN; return Number.isFinite(n)?Math.max(min,Math.min(max,Math.round(n))):fallback; }
function decimal(v:unknown,fallback:number,min:number,max:number){const n=typeof v==="number"||(typeof v==="string"&&v.trim())?Number(v):NaN;return Number.isFinite(n)?Math.max(min,Math.min(max,n)):fallback;}
function color(v:unknown,fallback:string){const s=str(v,7);return /^#[0-9a-f]{6}$/i.test(s)?s:fallback;}
export function heroLink(value:unknown){ const s=str(value,2048);return /^\/(?![/\\])[^\\\s]*$/.test(s)||/^https?:\/\/[^\s]+$/i.test(s)?s:""; }
export function heroSlug(value:unknown){const s=str(value,180).toLowerCase();return /^[\p{L}\p{N}]+(?:[-_][\p{L}\p{N}]+)*$/u.test(s)?s:"";}
export function heroRatio(value:unknown){const s=str(value,20);const m=/^(\d+(?:\.\d+)?):(\d+(?:\.\d+)?)$/.exec(s);if(!m)return "1:1";const a=Number(m[1]),b=Number(m[2]);return a>0&&b>0&&a/b>=.2&&a/b<=5?`${a}:${b}`:"1:1";}
export function normalizeHeroPanel(value:unknown):HeroPanelConfig{
 const x=record(value); const columns=num(x.columns,2,1,6);const ids=new Set<string>();
 const blocks:HeroBlock[]=[];
 for(const [i,raw] of (Array.isArray(x.blocks)?x.blocks.slice(0,40):[]).entries()){
  const b=record(raw);let id=str(b.id,100)||`hero-${i}`;while(ids.has(id))id+=`-${i}`;ids.add(id);
  blocks.push({id,title:str(b.title,120),imageUrl:heroLink(b.imageUrl),railScale:num(b.railScale,100,50,150),link:heroLink(b.link),collectionSlug:heroSlug(b.collectionSlug),ratio:heroRatio(b.ratio),span:num(b.span,1,1,6),newRow:b.newRow===true,enabled:b.enabled!==false,action:b.action==="LINK"?"LINK":b.action==="EXPLORE"?"EXPLORE":"DEFAULT",mobileAction:b.mobileAction==="LINK"||b.mobileAction==="EXPLORE"?b.mobileAction:"DEFAULT",mobileRatio:str(b.mobileRatio,20)?heroRatio(b.mobileRatio):"",mobileSpan:num(b.mobileSpan,0,0,4),mobileNewRow:b.mobileNewRow==="YES"||b.mobileNewRow==="NO"?b.mobileNewRow:"DEFAULT"});
 }
 return {enabled:x.enabled===true,desktopLayout:x.mode==="SOCIAL"?"GRID":x.desktopLayout==="BAND"||x.desktopLayout==="RAIL"||x.desktopLayout==="MIXED"?x.desktopLayout:"GRID",
 bandImageUrl:heroLink(x.bandImageUrl),bandShade:num(x.bandShade,38,0,85),railWidth:num(x.railWidth,72,40,120),mode:x.mode==="SOCIAL"?"SOCIAL":x.mode==="PINTEREST"?"PINTEREST":"BLOCKS",socialHeight:num(x.socialHeight,750,300,1200),socialContent:x.socialContent!==false,socialDate:x.socialDate!==false,socialShop:x.socialShop!==false,background:x.background==="THEME"||x.background==="WHITE"||x.background==="CUSTOM"?x.background:"TRANSPARENT",color:color(x.color,"#F4EFE7"),opacity:num(x.opacity,100,0,100),textColor:color(x.textColor,"#FFFFFF"),width:num(x.width,33,15,65),position:x.position==="TOP"||x.position==="BOTTOM"?x.position:"CENTER",inset:num(x.inset,24,0,100),gap:num(x.gap,8,0,32),padding:num(x.padding,8,0,48),radius:num(x.radius,0,0,40),imageRadius:num(x.imageRadius,6,0,40),fontSize:num(x.fontSize,18,8,40),typographyMode:x.typographyMode==="CUSTOM"?"CUSTOM":"EDITORIAL",titleFont:normalizeFont(x.titleFont,"SERIF"),titleFontWeight:num(x.titleFontWeight,600,100,900),titleLineHeight:decimal(x.titleLineHeight,1.15,.8,2),subtitleFont:normalizeFont(x.subtitleFont,"SANS"),subtitleFontSize:num(x.subtitleFontSize,12,8,24),textAlign:x.textAlign==="CENTER"||x.textAlign==="RIGHT"?x.textAlign:"LEFT",titleCase:x.titleCase==="UPPERCASE"?"UPPERCASE":"ORIGINAL",columns,productColumns:num(x.productColumns,3,2,4),initialCount:num(x.initialCount,12,4,40),defaultBlockId:str(x.defaultBlockId,100),showName:x.showName!==false,showPrice:x.showPrice===true,mobileEnabled:x.mobileEnabled===true,mobileColumns:num(x.mobileColumns,2,1,4),mobileProductColumns:num(x.mobileProductColumns,2,1,3),mobileHeight:num(x.mobileHeight,320,160,650),mobileAction:x.mobileAction==="LINK"||x.mobileAction==="EXPLORE"?x.mobileAction:"DEFAULT",mobileAutoOpen:x.mobileAutoOpen===true,mobilePanelWidth:num(x.mobilePanelWidth,96,40,100),mobileCategoryWidth:num(x.mobileCategoryWidth,80,30,100),mobileGap:num(x.mobileGap,8,0,120),mobilePadding:num(x.mobilePadding,8,0,100),mobileLabelSize:num(x.mobileLabelSize,11,8,30),productNameSize:num(x.productNameSize,14,8,40),mobileProductNameSize:num(x.mobileProductNameSize,12,8,32),mobileResultsTitleSize:num(x.mobileResultsTitleSize,14,8,32),mobileCardWidth:num(x.mobileCardWidth,48,20,90),mobileTopGap:num(x.mobileTopGap,16,0,200),mobileBottomGap:num(x.mobileBottomGap,24,0,200),mobileCenter:x.mobileCenter===true,headingVi:str(x.headingVi,240),headingEn:str(x.headingEn,240),footerVi:str(x.footerVi,240),footerEn:str(x.footerEn,240),headingFont:normalizeFont(x.headingFont,"SERIF"),headingSize:num(x.headingSize,32,8,100),headingMobileSize:num(x.headingMobileSize,24,8,70),headingColor:color(x.headingColor,"#191916"),headingGap:num(x.headingGap,16,0,100),headingTopGap:num(x.headingTopGap,0,0,200),headingTracking:num(x.headingTracking,0,0,30),footerTracking:num(x.footerTracking,0,0,30),labelFont:normalizeFont(x.labelFont,x.titleFont?normalizeFont(x.titleFont,"SERIF"):"SERIF"),labelColor:color(x.labelColor,color(x.textColor,"#FFFFFF")),labelTracking:num(x.labelTracking,0,0,30),labelSize:num(x.labelSize,12,8,80),footerGap:num(x.footerGap,16,0,100),footerSize:num(x.footerSize,14,8,60),labelTopGap:num(x.labelTopGap,8,0,100),labelBottomGap:num(x.labelBottomGap,8,0,100),showDots:x.showDots!==false,hoverBorder:x.hoverBorder!==false,hoverColor:color(x.hoverColor,"#D6D0C4"),hoverWidth:num(x.hoverWidth,1,1,4),blocks};
}
export function heroBackground(c:HeroPanelConfig,theme:string){if(c.background==="TRANSPARENT")return "transparent";const hex=c.background==="WHITE"?"#FFFFFF":c.background==="THEME"?color(theme,"#F4EFE7"):c.color;return `${hex}${Math.round(c.opacity*255/100).toString(16).padStart(2,"0")}`;}
export function heroRows(blocks:HeroBlock[],columns:number,mobile=false){const rows:HeroBlock[][]=[];let used=0;for(const raw of blocks.filter(b=>b.enabled)){const block=mobile?{...raw,ratio:raw.mobileRatio||raw.ratio,span:raw.mobileSpan||raw.span,newRow:raw.mobileNewRow==="YES"?true:raw.mobileNewRow==="NO"?false:raw.newRow}:raw;const span=Math.min(columns,block.span);if(!rows.length||block.newRow||used+span>columns){rows.push([]);used=0;}rows[rows.length-1].push({...block,span});used+=span;}return rows;}
export function heroAction(c:HeroPanelConfig,b:HeroBlock,mobile=false){const action=mobile?(b.mobileAction&&b.mobileAction!=="DEFAULT"?b.mobileAction:c.mobileAction!=="DEFAULT"?c.mobileAction:b.action):b.action;return action==="EXPLORE"|| (action==="DEFAULT"&&c.mode==="PINTEREST") ? (b.collectionSlug?"EXPLORE":"LINK") : "LINK";}

// Same font families as the homepage editorial cards.
export function heroFont(value: unknown) { return fontFamily(value); }
export type HeroTypography = { titleFamily:string; titleSize:string|number; titleWeight:string|number; titleLineHeight:string|number; subtitleFamily:string; subtitleSize:string|number; };
export function heroTypography(c:HeroPanelConfig, editorial?:HeroTypography):HeroTypography {
 if(c.typographyMode === "EDITORIAL") return editorial ?? {titleFamily:heroFont("SERIF"),titleSize:20,titleWeight:600,titleLineHeight:1.05,subtitleFamily:heroFont("SANS"),subtitleSize:10};
 return {titleFamily:heroFont(c.titleFont),titleSize:c.fontSize,titleWeight:c.titleFontWeight,titleLineHeight:c.titleLineHeight,subtitleFamily:heroFont(c.subtitleFont),subtitleSize:c.subtitleFontSize};
}


export function heroMixedRows(blocks: HeroBlock[]): HeroBlock[][] {
  const rows: HeroBlock[][] = [];
  let pair: HeroBlock[] = [];

  for (const block of blocks) {
    if (!block.enabled) continue;
    const [width,height] = heroRatio(block.ratio).split(":").map(Number);
    if (width * 10 === height * 8) {
      if (pair.length) rows.push(pair);
      rows.push([{...block,ratio:"8:10",span:2}]);
      pair = [];
      continue;
    }

    pair.push({...block,ratio:"1:1",span:1});
    if (pair.length === 2) {
      rows.push(pair);
      pair = [];
    }
  }

  if (pair.length) rows.push(pair);
  return rows;
}
