export function hashDistance(a:string,b:string){if(a.length!==64||b.length!==64)return 64;return [...a].reduce((n,x,i)=>n+Number(x!==b[i]),0);}
export function cosine(a:number[],b:number[]){if(!a.length||a.length!==b.length)return 0;let dot=0,aa=0,bb=0;for(let i=0;i<a.length;i++){dot+=a[i]*b[i];aa+=a[i]**2;bb+=b[i]**2;}return aa&&bb?dot/Math.sqrt(aa*bb):0;}
export function codes(s:string){return [...new Set(s.toUpperCase().match(/\b[A-Z]{1,8}\d{2,8}\b/g)||[])];}
export type Candidate={id:string;name:string;slug:string;score:number;reason:string;imageUrl?:string};
