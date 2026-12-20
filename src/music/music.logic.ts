export const LEASE_MS = 36_000;
export const RULE_TIMEZONE = 'Asia/Ho_Chi_Minh';
export type MusicRule = { days: number[]; start: string; end: string; playlistId: string };
export function validTime(s: unknown): s is string {
  return typeof s === 'string' && /^(?:[01]\d|2[0-3]):[0-5]\d$/.test(s);
}
export function vnClock(now = new Date()) {
  const parts = new Intl.DateTimeFormat('en-GB', {timeZone: RULE_TIMEZONE, weekday:'short', hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).formatToParts(now);
  const get = (t: string) => parts.find(p=>p.type===t)?.value || '';
  return {day:['Sun','Mon','Tue','Wed','Thu','Fri','Sat'].indexOf(get('weekday')), time:get('hour')+':'+get('minute')};
}
export function selectRule(rules: MusicRule[], now = new Date()) {
  const {day,time} = vnClock(now);
  return rules.find(r=>r.days.includes(day) && r.start<=time && time<r.end) || null;
}
export function nextIndex(index: number, size: number, dir = 1, shuffle = false, random=Math.random) {
  if(size<=1) return 0;
  if(shuffle && dir===1) return (index+1+Math.floor(random()*(size-1)))%size;
  return ((index+dir)%size+size)%size;
}
export function actualStatus(s: {enabled:boolean; deviceHash:string|null; leaseUntil:Date|null; heartbeatAt:Date|null; actualStatus:string; actualRevision:number; revision:number}, now=new Date()) {
  if(!s.enabled) return 'DISABLED';
  if(!s.deviceHash) return 'UNPAIRED';
  if(!s.leaseUntil || s.leaseUntil<=now || !s.heartbeatAt || now.getTime()-s.heartbeatAt.getTime()>LEASE_MS) return 'OFFLINE';
  return s.actualRevision===s.revision ? s.actualStatus : 'SYNCING';
}
