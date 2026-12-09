export const defaults={title:'The 1970 Journal',subtitle:'Inspired by the Past. Designed for Today.',description:'Khám phá phong cách của riêng bạn.',font:'SERIF',bodyFont:'SANS',background:'',color:'#191919',desktopColumns:5,mobileColumns:2,desktopGap:10,mobileGap:6,radius:2,titleSize:48,mobileTitleSize:30,topSpace:44,bottomSpace:28,maxWidth:1600,heroUrl:'',heroType:'image',heroHeight:400,mobileHeroHeight:260,showSave:true,showShop:true,showOriginal:false,showRelated:true,hover:'fade'};
export type InspirationSettings=typeof defaults;
export function normalize(input:unknown):InspirationSettings{
 const x=input&&typeof input==='object'?input as Record<string,unknown>:{};
 const str=(k:keyof InspirationSettings,n=200)=>typeof x[k]==='string'?(x[k] as string).slice(0,n):String(defaults[k]);
 const num=(k:keyof InspirationSettings,min:number,max:number)=>typeof x[k]==='number'&&Number.isFinite(x[k])?Math.max(min,Math.min(max,Math.round(x[k] as number))):Number(defaults[k]);
 const bool=(k:keyof InspirationSettings)=>typeof x[k]==='boolean'?x[k] as boolean:Boolean(defaults[k]);
 const color=(k:'background'|'color')=>/^#[0-9a-f]{6}$/i.test(str(k))?str(k):defaults[k];
 const font=(k:'font'|'bodyFont')=>/^(SERIF|SANS|TIMES|BASKERVILLE|SYSTEM|VERDANA|GF:[A-Za-z0-9 -]{1,60})$/.test(str(k))?str(k):defaults[k];
 let heroUrl='';try{const u=new URL(str('heroUrl',2048));if(u.protocol==='https:'&&!u.username&&!u.password)heroUrl=u.href;}catch{}
 return {title:str('title'),subtitle:str('subtitle'),description:str('description',500),font:font('font'),bodyFont:font('bodyFont'),background:color('background'),color:color('color'),desktopColumns:num('desktopColumns',3,6),mobileColumns:num('mobileColumns',1,3),desktopGap:num('desktopGap',0,40),mobileGap:num('mobileGap',0,40),radius:num('radius',0,32),titleSize:num('titleSize',16,100),mobileTitleSize:num('mobileTitleSize',14,64),topSpace:num('topSpace',0,160),bottomSpace:num('bottomSpace',0,160),maxWidth:num('maxWidth',600,2400),heroUrl,heroType:x.heroType==='video'?'video':'image',heroHeight:num('heroHeight',160,900),mobileHeroHeight:num('mobileHeroHeight',120,700),showSave:bool('showSave'),showShop:bool('showShop'),showOriginal:bool('showOriginal'),showRelated:bool('showRelated'),hover:x.hover==='zoom'?'zoom':x.hover==='none'?'none':'fade'};
}
