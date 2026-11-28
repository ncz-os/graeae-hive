/* GRAEAE Hive Mind dashboard script (Phase 1c: extracted from dashboard.html) */
'use strict';
const BUS = location.origin;
let _myUrn = null;
let _editingJobId = null;
let _submitOpen = false;
let _sessionPromise = null;

// ── helpers ──────────────────────────────────────────────────────────
function esc(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
// Per-panel change detection: JSON signature of a panel's data. If a refresh
// produced the SAME data, the panel skips its innerHTML rebuild entirely (no
// flicker, no lost scroll/expansion, no needless reflow).
const _panelSig={};
function unchanged(key,data){const s=JSON.stringify(data);if(_panelSig[key]===s)return true;_panelSig[key]=s;return false;}
function td(html,cls=''){const t=document.createElement('td');t.className=cls;if(html instanceof Node)t.appendChild(html);else t.innerHTML=html;return t;}
async function establishSession(){
  // LAN-trusted bus (operator 2026-10-15): the fleet is local-LAN only and the
  // bus requires NO auth, so there is no administrator token to enter and no
  // /v1/auth/session route. This is a no-op kept so api() callers don't change.
  return {};
}
async function api(method,path,body,retry=true){
  // ── api timeout (NG2-HV-013): one hung socket must not pin _refreshing
  // forever. Every fetch races a bounded timer; on expiry the request is
  // aborted and the caller gets a 'timeout' error that loadSnapshot and
  // refreshAll already collect, so the refresh cycle always settles.
  const timeoutMs=Number((typeof window!=='undefined'&&window.HIVE_DASHBOARD_API_TIMEOUT_MS)??20000)||20000;
  const ctrl=typeof AbortController!=='undefined'?new AbortController():null;
  const timer=ctrl?setTimeout(()=>{try{ctrl.abort();}catch(_){/*noop*/}},timeoutMs):null;
  const opts={method,credentials:'same-origin',headers:{'Content-Type':'application/json'}};
  if(path.startsWith('/v2/events/log?'))opts.cache='no-store';
  if(body)opts.body=JSON.stringify(body);
  if(ctrl)opts.signal=ctrl.signal;
  let r;
  try{
    r=await fetch(BUS+path,opts);
  }catch(e){
    if(e&&(e.name==='AbortError'||(ctrl&&ctrl.signal&&ctrl.signal.aborted))){
      const t=new Error('timeout after '+timeoutMs+'ms: '+method+' '+path);t.code='timeout';throw t;
    }
    throw e;
  }finally{
    if(timer)clearTimeout(timer);
  }
  const j=await r.json().catch(()=>({}));
  if(r.status===401&&retry){await establishSession();return api(method,path,body,false);}
  if(!r.ok){const e=new Error(j.detail||JSON.stringify(j));e.status=r.status;e.detail=j.detail;throw e;}
  return j;
}
// ── consecutive-refresh failures (NG2-HV-013): N failed refreshes in a
// row mean the bus is down, not merely one slow feed. The meta line then
// names the outage start so a frozen-looking board still says when it lost
// contact; a clean cycle resets the counter.
let _busFails=0, _busDownSince=null;
const BUS_DOWN_AFTER=2;
function noteBusResult(ok){
  if(ok){_busFails=0;_busDownSince=null;return;}
  _busFails++;
  if(_busFails>=BUS_DOWN_AFTER&&!_busDownSince)_busDownSince=new Date();
}
function busDownText(){
  if(!_busDownSince||_busFails<BUS_DOWN_AFTER)return '';
  return 'bus unreachable since '+_busDownSince.toLocaleTimeString();
}
// ── end api timeout ────────────────────────────────────────────────────
function relTime(ts){if(!ts)return '';const d=(Date.now()/1000-ts);if(d<0)return untilTime(ts);if(d<60)return Math.round(d)+'s ago';if(d<3600)return Math.round(d/60)+'m ago';return Math.round(d/3600)+'h ago';}
function untilTime(ts){if(!ts)return '';const d=(ts-Date.now()/1000);if(d<=0)return 'expired';if(d<60)return 'in '+Math.round(d)+'s';if(d<3600)return 'in '+Math.round(d/60)+'m';return 'in '+Math.round(d/3600)+'h';}
function pbar(p){return `<span class="pbar"><span class="pbar-fill" style="width:${Math.min(100,p)}%"></span></span>`;}
function badgeCls(s){return 'badge badge-'+(s||'queued');}

// ── kind colours: review / verify / code / other (operator 2026-11-09, 11-11) ──
// REVIEW work (review:*), VERIFY work (verify:*: tests only, no model review),
// CODE/authoring work (build:*, loop, e2e*, fix*, code-edit) and anything else
// each get their own colour (operator 2026-11-11: "color code reviewing, coding
// and other activities better so we understand what is occurring").
// The Worker Pool slot chips, the queue/claimed lists and the lifecycle
// drill-down all read these. Each row also shows the model a worker is
// actually running (claimed_model) with the runtime that reports it
// (claimed_runtime: cerberus-reviewer = gpt-oss, tydeus-reviewer = gemma 26B,
// qwen38 = coder or reviewer). Small legend in the Fleet panel header.
function kindClass(kind){
  const k=String(kind||'').toLowerCase();
  if(k.startsWith('review'))return 'kind-review';
  if(k.startsWith('verify'))return 'kind-verify';
  if(k.startsWith('build')||k.startsWith('loop')||k.startsWith('e2e')||k.startsWith('fix')||k==='code-edit')return 'kind-code';
  return 'kind-other';
}
// Seat lanes (operator 2026-11-11: "the freebuff and the agy lanes need to be more clearly identified"): the
// STUDIO seat workers register as claude-code and report the seat's model, so name the lane from the job's route
// pin (preferred_models) or the claiming agent, and show it as a badge instead of the misleading runtime.
const SEAT_LANES=[['freebuff','FREEBUFF','lane-freebuff'],['agy','AGY','lane-agy']];
function seatLane(j){
  const prefs=Array.isArray(j&&j.preferred_models)?j.preferred_models:[];
  const hay=(prefs.join(' ')+' '+String((j&&j.claimed_by)||'')+' '+String((j&&j.claimed_runtime)||'')).toLowerCase();
  for(const [needle,label,cls] of SEAT_LANES){ if(new RegExp('(^|[^a-z])'+needle+'([^a-z]|$)').test(hay))return {label,cls}; }
  return null;
}
// verify jobs are deterministic (clone, suite on base and head, failure diff): no model runs (operator 2026-11-11:
// "it should not use a model if it is deterministic"). The claimed_model on their row is only the claiming worker.
function isVerifyJob(j){return String((j&&j.kind)||'').toLowerCase().startsWith('verify');}
function modelRuntimeLabel(j){
  if(isVerifyJob(j))return 'tests · no model';
  const lane=seatLane(j);
  if(lane){ const sm=String((j&&j.claimed_model)||''); return `<span class="lane-badge ${lane.cls}">${lane.label}</span>`+(sm?' '+esc(sm):''); }
  const m=String((j&&j.claimed_model)||''),rt=String((j&&j.claimed_runtime)||'');
  if(m&&rt&&m!==rt)return esc(m)+' ('+esc(rt)+')';
  if(m&&m!=='zoder')return esc(m);
  if(rt)return esc(rt);
  return 'zoder · model unreported';
}
function kindLegendHTML(){
  return '<span class="kind-legend"><span class="kind-k"><span class="kind-sw kind-review" aria-hidden="true"></span>REVIEW</span>'
    +'<span class="kind-k"><span class="kind-sw kind-verify" aria-hidden="true"></span>VERIFY (tests)</span>'
    +'<span class="kind-k"><span class="kind-sw kind-code" aria-hidden="true"></span>CODE (build, loop, e2e, fix)</span>'
    +'<span class="kind-k"><span class="kind-sw kind-other" aria-hidden="true"></span>OTHER</span></span>';
}
// ── end kind colours ───────────────────────────────────────────────────

// ── provider visibility: virtual tool boxes + four cards (operator 2026-11-21) ──
// Four DISTINCT things, never merged:
//   Codex     = the TOOL (ChatGPT plan via OAuth, zero marginal cost, weekly quota)
//   GPT       = OpenAI API SPEND (API credit grants, metered)
//   Claude    = the TOOL (Claude Code sessions/agents, including orchestrators)
//   Anthropic = API SPEND (Claude API credit, metered; includes the orchestrator routes)
function provFamilyOf(j){
  const p=String((j&&(j.claimed_provider||j.provider))||'').toLowerCase();
  const r=String((j&&j.claimed_runtime)||'').toLowerCase();
  const m=String((j&&j.claimed_model)||'').toLowerCase();
  // The MODEL decides: Google seat reviewers register as claude-code agents but
  // run Gemini, so their jobs are never Claude work (mirrors the backend mapping).
  if(m.indexOf('gemini')===0)return 'google';
  if(r.indexOf('codex')===0)return 'codex';
  if(r.indexOf('claude-code')===0||r.indexOf('claude-cli')===0)return 'claude-code';
  if(p==='google'||p.indexOf('gemini')===0)return 'google';
  if(p)return p;
  return null;
}
// The physical host an agent runs on: the registration/heartbeat metadata
// (metadata.host / workstation / origin_host / running_on) wins, then the
// bus-computed physical_host, then the URN host. Mirrors
// hive.bus.domain.provider_families.metadata_host. Returns null when no field
// is present so the virtual box can say so on the card.
function virtualHostOf(a){
  const meta=a&&a.metadata;
  const src=(typeof meta==='string')?(function(){try{return JSON.parse(meta);}catch(e){return null;}}()):(meta||{});
  const keys=['host','workstation','origin_host','running_on'];
  for(const k of keys){
    const v=src&&typeof src==='object'?src[k]:null;
    if(typeof v==='string'&&v.trim())return v.trim();
  }
  if(typeof a.physical_host==='string'&&a.physical_host.trim())return a.physical_host.trim();
  if(typeof a.host==='string'&&a.host.trim())return a.host.trim();
  return null;
}
// The Codex / Claude Code virtual host boxes: each lists its agents/sessions and
// its current/recent jobs, and for each one WHICH PHYSICAL HOST it runs on.
function virtualHostModel(snap){
  const now=Date.now()/1000;
  const cutoff=now-Number((snap&&snap.hideOfflineAfterS)!=null?snap.hideOfflineAfterS:21600);
  const agents=Array.isArray(snap&&snap.agents)?snap.agents:[];
  // running and claimed are separate status lists; de-duplicate by job id so a
  // job never appears twice in a box.
  const _seen=new Set();
  const jobs=[];
  for(const j of [...((snap&&snap.running)||[]),...((snap&&snap.claimed)||[])]){
    if(!j||_seen.has(j.id))continue;
    _seen.add(j.id);jobs.push(j);
  }
  const boxes=[
    {name:'Codex',kind:'codex',agents:[],jobs:[],note:''},
    {name:'Claude Code',kind:'claude-code',agents:[],jobs:[],note:''},
  ];
  for(const a of agents){
    if(!a||['offline','stale'].includes(a.status)||Number(a.last_heartbeat||0)<cutoff)continue;
    const kind=String(a.kind||'').toLowerCase(),runtime=String(a.runtime||'').toLowerCase();
    let f=a.family||null;
    // The MODEL decides, even over an older bus that still labels Gemini seat agents claude-code.
    if(String(a.model||'').toLowerCase().indexOf('gemini')===0)f='google';
    if(!f){
      if(kind==='codex'||runtime.indexOf('codex')===0)f='codex';
      else if(kind==='claude-code'||runtime.indexOf('claude-code')===0||runtime.indexOf('claude-cli')===0)f='claude-code';
    }
    const box=boxes.find(b=>b.kind===f);
    if(!box)continue;
    const host=virtualHostOf(a);
    box.agents.push({
      urn:String(a.urn||''),kind:String(a.kind||f),host:host,
      hostKnown:!!host,
      model:String(a.model||''),status:String(a.status||''),
      cwd:a.metadata&&typeof a.metadata==='object'&&typeof a.metadata.cwd==='string'?String(a.metadata.cwd).split('/').pop():null,
    });
  }
  for(const j of jobs){
    const f=provFamilyOf(j);
    const box=boxes.find(b=>b.kind===f);
    if(!box)continue;
    const by=String(j.claimed_by||'');
    const parts=by.split(':');
    // URN form is urn:agent:<kind>:<host>:<session>; non-standard claimed_by
    // (human-submitted jobs, other formats) yields no host — never guess.
    const host=(by.startsWith('urn:agent:')&&parts.length>=5)?String(parts[3]||'')||null:null;
    box.jobs.push({
      id:String(j.id||''),kind:String(j.kind||'?'),
      model:String(j.claimed_model||''),host:host,
      status:String(j.status||''),
    });
  }
  // Per-box notes, never overwritten by the other box's state: an empty box
  // says so; a box with agents whose physical host is unknown says that too.
  for(const b of boxes){
    if(!b.agents.length){
      b.note=b.kind==='codex'?'no codex workers registered':'no claude-code agents registered';
    }else if(b.agents.some(a=>!a.hostKnown)){
      b.note='host missing in registration/heartbeat metadata for some sessions';
    }else{
      b.note='';
    }
  }
  return boxes;
}
function renderVirtualHostBoxes(snap,grid){
  if(!grid)return;
  for(const b of virtualHostModel(snap)){
    const card=document.createElement('div');
    card.className='worker-card virtual-host host-ok';
    card.id='virtual-host-'+(b.kind==='codex'?'codex':'claude-code');
    card.setAttribute('data-host','virtual:'+b.kind);
    const agents=b.agents.map(a=>
      `<div class="vh-agent"><b>${esc(a.kind)}</b>${a.cwd?` <span class="dim">cwd=${esc(a.cwd)}</span>`:''} <span class="dim">on ${esc(a.host||'?')}</span>${!a.hostKnown?' <span class="dim">(host missing)</span>':''}</div>`
    ).join('');
    const jobs=b.jobs.slice(0,8).map(j=>
      `<button type="button" class="wc-jobchip kind-other" data-job="${esc(j.id)}">${esc(j.kind)}${j.model?` <span class="dim">[${esc(j.model)}]</span>`:''} <span class="dim">on ${esc(j.host||'?')}</span></button>`
    ).join(' ');
    const recent=Math.max(0,b.jobs.length-8);
    card.innerHTML=
      `<div class="wc-agent"><span class="wc-dot"></span> ${esc(b.name)} <span class="cap-chip">VIRTUAL</span> <span class="wc-health h-ok">tool</span></div>`
      +`<div class="wc-desc dim">runs on physical hosts: ${esc(b.jobs.length||b.agents.length?[...new Set(b.jobs.concat(b.agents).map(x=>x.host).filter(Boolean))].join(', '):'?')}</div>`
      +(b.note?`<div class="vh-note dim">${esc(b.note)}</div>`:'')
      +`<div class="vh-block">agents/sessions (${b.agents.length}):</div>${agents||'<div class="dim">none online</div>'}`
      +`<div class="vh-block">current/recent jobs (${b.jobs.length}${recent?` · +${recent} more`:''}):</div>${jobs||'<div class="dim">none running or claimed</div>'}`;
    grid.appendChild(card);
  }
}
// The four provider cards (Codex/GPT/Claude/Anthropic), kept separate. Each
// shows an explicit 'no data' state with the reason when a source is missing.
function formatProviderTimestamp(value){
  const date=new Date(Number(value)*1000);
  return isFinite(date.getTime())?date.toISOString():'';
}
function renderProviderCards(snap,box){
  if(!box)box=document.getElementById('provider-cards');
  if(!box)return;
  while(box.firstChild)box.removeChild(box.firstChild);
  const now=Date.now()/1000;
  const s=snap||{};
  const summary=s.providerSummary||null;
  const facts=s.providerFacts||null;
  const spend=s.spendStats||null;
  const vm=virtualHostModel(snap);
  const fam=fam=>summary&&summary.families&&summary.families[fam]&&summary.families[fam]['24h']||null;
  const fact=(family,metric)=>{const f=Array.isArray(facts&&facts.facts)?facts.facts:[];return f.find(x=>x&&x.provider_family===family&&x.metric===metric)||null;};
  const factReason=(family)=>{const f=Array.isArray(facts&&facts.facts)?facts.facts.filter(x=>x&&x.provider_family===family):[];return f.length?f:null;};
  const boxFam=kind=>vm.find(b=>b.kind===kind)||{agents:[],jobs:[]};

  const card=()=>{
    const c=document.createElement('div');c.className='prov-card';return c;
  };
  const row=(label,value,cls)=>`<div class="pc-row ${cls||''}"><span class="pc-l">${esc(label)}</span><span class="pc-v">${esc(String(value??'—'))}</span></div>`;
  const nodata=(reason)=>`<div class="pc-nodata dim">no data: ${esc(reason||'source missing')}</div>`;

  // ── Codex (tool) ──
  {
    const c=card();c.id='prov-card-codex';c.className+=' pc-codex';
    const f=fam('codex');const b=boxFam('codex');
    const quota=fact('codex','weekly_quota_remaining_pct');const reset=fact('codex','weekly_quota_reset_at');
    const resetTok=fact('codex','full_reset_tokens_remaining');const resetExp=fact('codex','full_reset_tokens_expires_at');
    // When providerFacts is missing entirely (endpoint not available), never
    // mark a value stale — only trust the backend stale flag when present.
    const staleNow=(facts&&facts.stale_after_seconds)?now-Number(facts.stale_after_seconds):null;
    const stale=quota&&staleNow!=null&&quota.as_of&&quota.as_of<staleNow;
    c.innerHTML=`<div class="pc-title">Codex <span class="cap-chip">TOOL</span></div>`
      +row('jobs 24h',f?f.jobs:null)+row('in-flight',f?f.in_flight:null)+row('sessions',b.agents.length)
      +(quota?row('weekly quota',`${quota.value}${quota.unit||''}`+(reset&&formatProviderTimestamp(reset.value)?` · resets ${formatProviderTimestamp(reset.value)}`:'')+(quota.stale?' · stale':'')+(quota.source_note?` · ${quota.source_note}`:''),'pc-plan')
        :nodata('plan quota not recorded (no vendor API)'))
      +(resetTok?row('full-reset tokens',`${resetTok.value}${resetTok.unit||''}`+(resetExp&&formatProviderTimestamp(resetExp.value)?` · expires ${formatProviderTimestamp(resetExp.value)}`:''),'pc-plan')
        :nodata('full-reset tokens not recorded'));
    box.appendChild(c);
  }
  // ── GPT (OpenAI API) ──
  {
    const c=card();c.id='prov-card-openai';c.className+=' pc-openai';
    const f=fam('openai');const grant=fact('openai','credit_grant_balance_usd');const grantExp=fact('openai','credit_grant_expires_at');
    const metered=spend&&spend.metered&&spend.metered.openai?spend.metered.openai:null;
    const window24=metered&&metered.windows&&metered.windows['24h'];
    c.innerHTML=`<div class="pc-title">GPT (OpenAI API) <span class="cap-chip">API</span></div>`
      +row('jobs 24h',f?f.jobs:null)+row('cost 24h',f&&f.cost_usd!=null?'$'+f.cost_usd.toFixed(4):null)
      +(grant?row('credit grant',`$${grant.value}${grant.unit||''}`+(grantExp&&formatProviderTimestamp(grantExp.value)?` · expires ${formatProviderTimestamp(grantExp.value)}`:'')+(grant.stale?' · stale':'')+(grant.source_note?` · ${grant.source_note}`:''),'pc-plan')
        :nodata('credit grant not recorded (vendor console only)'))
      +row('metered spend 24h',metered?(window24&&window24.usd!=null?'$'+window24.usd.toFixed(4):`collector state: ${metered.state||'unknown'}`):'collector not running');
    box.appendChild(c);
  }
  // ── Claude (tool) ──
  {
    const c=card();c.id='prov-card-claude-code';c.className+=' pc-claude-code';
    const f=fam('claude-code');const b=boxFam('claude-code');
    const sess=fact('claude-code','sessions_online');
    c.innerHTML=`<div class="pc-title">Claude (tool) <span class="cap-chip">TOOL</span></div>`
      +row('sessions/agents online',b.agents.length)
      +row('jobs 24h',f?f.jobs:null)+row('in-flight',f?f.in_flight:null)
      +(b.agents.length?row('hosts',b.agents.map(a=>a.host||'?').join(', ')):'')+ (sess?row('recorded sessions',`${sess.value}${sess.unit||''}`+(sess.stale?' · stale':'')):'');
    if(!b.agents.length&&!f)c.innerHTML+=nodata('no claude-code agents registered');
    box.appendChild(c);
  }
  // ── Anthropic (API) ──
  {
    const c=card();c.id='prov-card-anthropic';c.className+=' pc-anthropic';
    const f=fam('anthropic');const credit=fact('anthropic','credit_remaining_usd');const creditExp=fact('anthropic','credit_expires_at');const pace=fact('anthropic','daily_pace_usd');
    const metered=spend&&spend.metered&&spend.metered.anthropic?spend.metered.anthropic:null;
    const window24=metered&&metered.windows&&metered.windows['24h'];
    c.innerHTML=`<div class="pc-title">Anthropic (API) <span class="cap-chip">API</span></div>`
      +row('jobs 24h',f?f.jobs:null)+row('cost 24h',f&&f.cost_usd!=null?'$'+f.cost_usd.toFixed(4):null)
      +(credit?row('credit remaining',`$${credit.value}${credit.unit||''}`+(creditExp&&formatProviderTimestamp(creditExp.value)?` · expires ${formatProviderTimestamp(creditExp.value)}`:'')+(credit.stale?' · stale':'')+(credit.source_note?` · ${credit.source_note}`:''),'pc-plan')
        :nodata('Claude API credit not recorded (vendor console only)'))
      +(pace?row('daily pace',`$${pace.value}${pace.unit||''}`,'pc-plan'):'')
      +row('metered spend 24h',metered?(window24&&window24.usd!=null?'$'+window24.usd.toFixed(4):`collector state: ${metered.state||'unknown'}`):'collector not running')
      +row('anthropic jobs in-flight',f?f.in_flight:null);
    box.appendChild(c);
  }
  // ── Gemini (Google seat reviewers) ──
  {
    const c=card();c.id='prov-card-google';c.className+=' pc-google';
    const f=fam('google');
    c.innerHTML=`<div class="pc-title">Gemini (seat) <span class="cap-chip">TOOL</span></div>`
      +row('jobs 24h',f?f.jobs:null)+row('in-flight',f?f.in_flight:null);
    box.appendChild(c);
  }
}
// ── end provider visibility ───────────────────────────────────────────

// ── registration & heartbeat ──────────────────────────────────────────
async function registerAgent(){
  try{
    const r=await api('POST','/v1/agents/register',{
      host:'dashboard-browser',runtime:'human',kind:'human',
      autonomy_level:'interactive',auth_method:'unknown',
      capabilities:['job-submit','triage','cancel'],
      version:'dashboard-2026-05',
    });
    _myUrn=r.urn;
    const el=document.getElementById('meta-reg');
    el.textContent='agent: '+r.urn.split(':').slice(2,4).join('@');
    el.className='pill online';
    document.getElementById('submit-btn').disabled=false;
    setInterval(()=>api('POST','/v1/agents/heartbeat',{urn:_myUrn,status:'online'}).catch(()=>{}),25000);
  }catch(e){
    const el=document.getElementById('meta-reg');
    el.textContent='agent: reg failed — '+e.message.slice(0,40);
    el.className='pill err';
  }
}

// ── submit form ───────────────────────────────────────────────────────
function toggleSubmit(){
  // Collapsing only hides the form. Its visible values and the hidden
  // carry-over stay together until submit, Cancel or Clear resets both.
  _submitOpen=!_submitOpen;
  document.getElementById('submit-body').className=_submitOpen?'open':'';
  document.getElementById('submit-toggle').textContent=_submitOpen?'▲ collapse':'▼ expand';
}
function setStatus(msg,isErr=false){
  const el=document.getElementById('submit-status');
  el.textContent=msg;el.className=isErr?'err':'';
}
function clearForm(){
  ['f-desc','f-project','f-repo','f-head-branch'].forEach(id=>document.getElementById(id).value='');
  document.getElementById('f-priority').value=50;
  document.getElementById('f-kind').value='investigation';
  document.getElementById('f-tier').value='B';
  document.getElementById('f-eligible').value='';
  clearCarryover();
  cancelEdit();
  setStatus('');
}
function cancelEdit(){
  _editingJobId=null;
  clearCarryover();
  document.getElementById('edit-banner').className='';
  document.getElementById('submit-title').textContent='New Job';
}
// ── hidden carry-over state for resubmits ─────────────────────────────
// Fields that are not shown as editable inputs (required_capabilities,
// max_retries, eligible_hosts) plus the original job id, so a resubmit can
// preserve the source job's routing. Plain form inputs (repo, head_branch)
// are read directly from #f-repo / #f-head-branch at submit time.
let _carryover=null;
function setCarryover(job,opts={}){
  _carryover={
    parent_job_id:('parent_job_id' in opts)?opts.parent_job_id:(job&&job.id||null),
    required_capabilities:(job&&job.required_capabilities)||null,
    max_retries:(job&&typeof job.max_retries==='number')?job.max_retries:null,
    eligible_hosts:(job&&job.eligible_hosts)||null,
    site:(job&&job.site)||null,
    pr_number:(job&&typeof job.pr_number==='number')?job.pr_number:null,
    source_repo:(job&&job.repo)||'',
  };
}
function clearCarryover(){
  _carryover=null;
}
function fillFormFromJob(job){
  document.getElementById('f-desc').value=job.description||'';
  document.getElementById('f-priority').value=job.priority??50;
  document.getElementById('f-project').value=job.project||'';
  setSelectOrAdd(document.getElementById('f-kind'),job.kind||'investigation');
  document.getElementById('f-tier').value=(job.max_cost_tier||'B').toUpperCase();
  document.getElementById('f-eligible').value=(job.eligible_kinds||[]).join(', ');
  document.getElementById('f-repo').value=job.repo||'';
  document.getElementById('f-head-branch').value=job.head_branch||'';
}
function setSelectOrAdd(selectEl, value){
  if(!value)return;
  let found=false;
  for(const o of selectEl.options){if(o.value===value){found=true;break;}}
  if(!found){
    const o=document.createElement('option');
    o.value=o.textContent=value;
    selectEl.appendChild(o);
  }
  selectEl.value=value;
}
function fillFormForEdit(job){
  _editingJobId=job.id;
  fillFormFromJob(job);
  // An edit replaces the job; it is not a child of it.
  setCarryover(job,{parent_job_id:null});
  document.getElementById('edit-banner').className='show';
  document.getElementById('submit-title').textContent='Edit Job';
  if(!_submitOpen)toggleSubmit();
  document.getElementById('f-desc').focus();
  closeModalBtn();
  setStatus('');
}
async function submitJob(){
  if(!_myUrn){setStatus('Not registered yet — wait a moment',true);return;}
  const desc=document.getElementById('f-desc').value.trim();
  if(!desc){setStatus('Description required',true);return;}
  const eligible=document.getElementById('f-eligible').value
    .split(',').map(s=>s.trim()).filter(Boolean);
  const repo=document.getElementById('f-repo').value.trim();
  const headBranch=document.getElementById('f-head-branch').value.trim();
  // Resubmitting a job that had a repo, with the repo left blank, would
  // create a repo=None job that no worker can map (no_repo_mapping) and
  // dead-letters in ~70s. Warn — but allow the submit.
  const _co=_carryover;
  const _warnedRepo=!!(_co&&_co.source_repo&&repo==='');
  const body={
    submitter_urn:_myUrn,
    kind:document.getElementById('f-kind').value,
    description:desc,
    priority:parseInt(document.getElementById('f-priority').value,10)||50,
    max_cost_tier:document.getElementById('f-tier').value,
    eligible_kinds:eligible.length?eligible:undefined,
    project:document.getElementById('f-project').value.trim()||undefined,
    site:_co&&_co.site||undefined,
    repo:repo||undefined,
    head_branch:headBranch||undefined,
    pr_number:_co&&_co.pr_number||undefined,
    parent_job_id:_co&&_co.parent_job_id||undefined,
    required_capabilities:_co&&_co.required_capabilities||undefined,
    max_retries:_co&&typeof _co.max_retries==='number'?_co.max_retries:undefined,
    eligible_hosts:_co&&_co.eligible_hosts||undefined,
  };
  const btn=document.getElementById('submit-btn');
  btn.disabled=true;
  setStatus('Submitting…');
  try{
    const oldId=_editingJobId;
    cancelEdit();
    const r=await api('POST','/v1/jobs',body);
    if(oldId){
      try{await api('PATCH','/v1/jobs/'+oldId,{status:'cancelled'});}catch(_){}
    }
    const shortId=r.id.slice(0,8);
    // clearForm() resets the status line, so it runs before the messages.
    clearForm();
    if(r.cache_hit){
      setStatus(`✓ Cache hit — job ${shortId} done instantly`);
    } else {
      setStatus(`✓ Job ${shortId} queued — watching for agent pickup…`);
    }
    if(_warnedRepo)setStatus(`⚠ Job ${shortId} queued WITHOUT a repo (source job had one) — workers can't map it, it will likely dead-letter. Reopen with repo filled in if that was a mistake.`,true);
    await refreshAll();
  }catch(e){
    setStatus('Error: '+e.message,true);
    _editingJobId=_editingJobId; // restore if edit was set
  }finally{
    btn.disabled=false;
  }
}

// ── cancel job ────────────────────────────────────────────────────────
async function cancelJob(id,e){
  if(e)e.stopPropagation();
  if(!confirm('Cancel job '+id.slice(0,8)+'?'))return;
  try{
    await api('PATCH','/v1/jobs/'+id,{status:'cancelled'});
    await refreshAll();
  }catch(err){alert('Cancel failed: '+err.message);}
}

// ── job detail modal ──────────────────────────────────────────────────
let _lastJobs=Object.create(null);
function jobCostLabel(job){
  if(job.estimated_cost_usd!=null)return '$'+job.estimated_cost_usd.toFixed(4);
  return job.result?.cost_estimate?'Unknown':'';
}

function showJobModal(job){
  _lastJobs[job.id]=job;
  document.getElementById('modal-title').textContent=
    `Job ${job.id.slice(0,12)}… · ${job.kind} · P${job.priority}`;
  const meta=document.getElementById('modal-meta');
  meta.innerHTML=[
    `<span class="${badgeCls(job.status)}">${esc(job.status)}</span>`,
    job.claimed_by?`<span>claimed by ${esc(job.claimed_by.split(':').slice(2,4).join('@'))}</span>`:'',
    job.claimed_at?`<span>claimed ${relTime(job.claimed_at)}</span>`:'',
    job.last_update_at?`<span>updated ${relTime(job.last_update_at)}</span>`:'',
    job.claim_lease_expires_at?`<span>lease ${untilTime(job.claim_lease_expires_at)}</span>`:'',
    job.claimed_model?`<span>model ${esc(job.claimed_model)}</span>`:'',
    job.claimed_provider?`<span>provider ${esc(job.claimed_provider)}</span>`:'',
    `<span>created ${relTime(job.started_at)}</span>`,
    job.ended_at?`<span>ended ${relTime(job.ended_at)}</span>`:'',
    jobCostLabel(job)?`<span>${jobCostLabel(job)}</span>`:'',
    (job.eligible_kinds||[]).length?`<span>eligible: ${esc((job.eligible_kinds).join(', '))}</span>`:'',
    // a link to this job (#tab=<tab>&job=<id>) that opens this modal again (2026-11-12)
    (job.kind!=='cp-decision'&&/^[0-9A-Za-z_-]{1,80}$/.test(String(job.id||'')))?`<a class="modal-link" href="#tab=${esc(typeof _activeTab==='string'?_activeTab:'jobs')}&amp;job=${esc(job.id)}" title="link to this job">🔗 link</a>`:'',
  ].filter(Boolean).join('');
  document.getElementById('modal-desc').textContent=job.description||'(no description)';
  // result display
  const resSec=document.getElementById('modal-result-sec');
  const rawSec=document.getElementById('modal-raw-sec');
  const resEl=document.getElementById('modal-result');
  const rawEl=document.getElementById('modal-raw');
  if(job.result){
    const r=job.result;
    const texts=[];
    if(r.summary)texts.push('SUMMARY\n'+r.summary);
    if(r.text)texts.push(r.text);
    if(r.output)texts.push('OUTPUT\n'+r.output);
    if(r.stdout)texts.push('STDOUT\n'+r.stdout);
    if(r.stderr)texts.push('STDERR\n'+r.stderr);
    if(r.files_changed&&r.files_changed.length)texts.push('FILES CHANGED\n'+r.files_changed.join('\n'));
    if(r.commits&&r.commits.length)texts.push('COMMITS\n'+r.commits.map(c=>(c&&c.sha)?(c.sha.slice(0,10)+' '+(c.subject||'')):c).join('\n'));
    if(r.review)texts.push('REVIEW: '+(r.review.verdict||'?')+(r.review.model?' ['+r.review.model+']':'')+'\n'+(r.review.text||''));
    if(r.models)texts.push('MODELS\n'+JSON.stringify(r.models));
    if(r.review_evidence)texts.push('REVIEWERS\n'+reviewerText(r));
    if(r.unreviewed)texts.push('\u26a0 UNREVIEWED: '+r.unreviewed);
    if(r.pushed_branch)texts.push('PUSHED BRANCH\n'+r.pushed_branch+(r.pushed_remote?(' @ '+r.pushed_remote):''));
    if(r.failure_reason)texts.push('FAILURE\n'+r.failure_reason);
    if(r.exit_code!==undefined)texts.push('exit_code: '+r.exit_code);
    if(texts.length){
      resEl.textContent=texts.join('\n\n──────\n\n');
      resSec.style.display='';
    } else {
      resSec.style.display='none';
    }
    rawEl.textContent=JSON.stringify(r,null,2);
    rawSec.style.display='';
  } else {
    resSec.style.display='none';
    rawSec.style.display='none';
    rawEl.textContent='';
  }
  // modal actions
  const acts=document.getElementById('modal-actions');
  acts.innerHTML='';
  if(job.status==='queued'||job.status==='offered'){
    const editBtn=document.createElement('button');
    editBtn.className='btn btn-ghost';
    editBtn.textContent='✏️ Edit & Resubmit';
    editBtn.onclick=()=>fillFormForEdit(job);
    acts.appendChild(editBtn);
    const cancelBtn=document.createElement('button');
    cancelBtn.className='btn btn-danger';
    cancelBtn.textContent='🗑 Cancel Job';
    cancelBtn.onclick=()=>cancelJob(job.id).then(closeModalBtn);
    acts.appendChild(cancelBtn);
  }
  const closeBtn=document.createElement('button');
  closeBtn.className='btn btn-ghost';
  closeBtn.textContent='Close';
  closeBtn.onclick=closeModalBtn;
  acts.appendChild(closeBtn);
  document.getElementById('modal-backdrop').className='open';
}
function closeModal(e){if(e&&e.target===document.getElementById('modal-backdrop'))closeModalBtn();}
function closeModalBtn(){
  document.getElementById('modal-backdrop').className='';
  // a #...&job=<id> address reopens the modal on reload: drop the job once the modal is closed
  try{if(/(^#|&)job=/.test(location.hash)&&typeof _activeTab==='string')history.replaceState(null,'','#tab='+_activeTab);}catch(_){}
}

// ── refresh panels ────────────────────────────────────────────────────
function refreshJobs(snap){
  if(typeof refreshQueueItems==='function'&&refreshQueueItems(snap))return; // work items in flight (2026-11-06)
  const all=[...(snap.queued||[]),...(snap.offered||[])].sort((a,b)=>b.priority-a.priority);
  if(unchanged('jobs',all))return;
  const cnt=all.length;
  document.getElementById('queue-cnt').textContent=`(${cnt})`;
  document.getElementById('meta-queue').textContent=cnt?cnt+' queued':'queue clear';
  const tb=document.querySelector('#jobs-tbl tbody');tb.innerHTML='';
  for(const j of all){
    const r=tb.insertRow();
    r.className='row-clickable';r.tabIndex=0;
    r.onclick=()=>showJobModal(j);
    r.appendChild(td(`${pbar(j.priority)} <b>${esc(j.priority)}</b>`));
    r.appendChild(td(`<span class="kind ${kindClass(j.kind)}">${esc(j.kind)}</span>${j.claimed_model||j.claimed_runtime?` <span class="dim">[${modelRuntimeLabel(j)}]</span>`:''}<br><span class="s-${esc(j.status)} dim" style="font-size:.78em">${esc(j.status)}</span>`));
    r.appendChild(td(`<small class="dim">${esc((j.description||'').slice(0,55))}</small>`));
    r.appendChild(td(jobCostLabel(j)||'-'));
    const actCell=td('');
    actCell.onclick=e=>e.stopPropagation();
    const acts=document.createElement('div');acts.className='act-btns';
    if(j.status==='queued'||j.status==='offered'){
      const eb=document.createElement('button');
      eb.className='btn btn-ghost btn-sm';eb.title='Edit & Resubmit';eb.textContent='✏️';
      eb.onclick=()=>fillFormForEdit(j);
      acts.appendChild(eb);
      const cb=document.createElement('button');
      cb.className='btn btn-danger btn-sm';cb.title='Cancel job';cb.textContent='✕';
      cb.onclick=(e)=>cancelJob(j.id,e);
      acts.appendChild(cb);
    }
    actCell.appendChild(acts);
    r.appendChild(actCell);
  }
}

// ── fleet model ───────────────────────────────────────────────────────
// ONE record per host (operator 2026-11-03), merged from three bus views that
// the old Worker Pool / Online agents / GPU Status / Fleet Hosts panels each
// re-fetched and re-rendered on their own:
//   /v1/agents?status=online   worker instances (kind==zeroclaw is the build
//                              fan-out pool) + the other agent pools per host
//   /v1/jobs running+claimed   what each worker instance is doing right now
//   /v1/hosts                  system-watcher specs, load, volumes, GPU/NPU
// Hosts are keyed case-insensitively (an agent URN says ULTRA, the watcher may
// say ultra). Maps use Object.create(null) because keys are untrusted URN/host
// strings (avoids __proto__/constructor prototype pollution).
function hostKey(s){return String(s||'').trim().toLowerCase()||'?';}
function buildFleetModel(agents,jobs,hosts,showOffline=false){
  // Agent kinds that are WORKERS (claim and run jobs; hive/core/roles.py
  // WORKER_ONLY_RUNTIMES less the per-host system watcher). The Worker Pool
  // counts these; everything else is an orchestrator or a daemon (audit
  // 2026-11-11, M22: only the literal 'zeroclaw' counted). Declared inside the
  // function: the characterisation tests evaluate the function on its own.
  const WORKER_KINDS=new Set(['zeroclaw','hermes','openclaw','ic-engine']);
  const degraded=!Array.isArray(agents);
  agents=Array.isArray(agents)?agents:[];
  jobs=Array.isArray(jobs)?jobs:[]; hosts=Array.isArray(hosts)?hosts:[];
  if(!showOffline){
    const hidden=new Set(hosts.filter(h=>h&&(h.stale||h.status==='offline'||h.status==='stale')).map(h=>hostKey(h.host)));
    hosts=hosts.filter(h=>h&&!hidden.has(hostKey(h.host)));
    agents=agents.filter(a=>a&&a.status!=='offline'&&a.status!=='stale'&&!hidden.has(hostKey((a.urn||'').split(':')[3]||a.host)));
  }
  const byClaimer=Object.create(null);
  for(const j of jobs){ if(j&&j.claimed_by) byClaimer[j.claimed_by]=j; }
  const recs=Object.create(null);
  const rec=name=>{const k=hostKey(name);return recs[k]||(recs[k]={key:k,host:String(name||'?'),total:0,busy:0,vtotal:0,vbusy:0,jobs:[],building:'',pools:[],sys:null});};
  for(const h of hosts){ if(!h||!h.host)continue; const r=rec(h.host); r.sys=h; r.host=String(h.host); }
  const other=[]; const poolIdx=Object.create(null);
  for(const a of agents){
    if(!a)continue;
    const host=(a.urn||'').split(':')[3]||a.host||'';
    const k=hostKey(host);
    const isWorker=WORKER_KINDS.has(String(a.kind||''));
    // verify-only workers (2026-11-11) run test suites and hold no model slot: counted apart from the model workers
    const isVerifyW=isWorker&&Array.isArray(a.capabilities)&&a.capabilities.includes('verify-only');
    if(isWorker){
      const h=rec(host||'?');
      if(isVerifyW)h.vtotal++; else h.total++;
      // build_busy is the worker's own build gate (a build orchestrator or busy
      // marker is present): the host is building and claims nothing new.
      const bb=a.metadata&&typeof a.metadata.build_busy==='string'?a.metadata.build_busy:'';
      if(bb&&!h.building)h.building=bb;
      // disk_full is the worker's disk gate (2026-11-02): the workspace filesystem is too full,
      // the host claims nothing new until space is freed.
      const df=a.metadata&&typeof a.metadata.disk_full==='string'?a.metadata.disk_full:'';
      if(df&&!h.building)h.building='disk-full '+df;
      const j=byClaimer[a.urn];
      if(j){ if(isVerifyW)h.vbusy++; else h.busy++; h.jobs.push(j); }
    }
    const pk=k+'|'+String(a.kind||'?')+'|'+(isVerifyW?'verify-only':String(a.model||''));
    let p=poolIdx[pk];
    if(!p){
      p=poolIdx[pk]={kind:String(a.kind||'?'),model:isVerifyW?'verify-only (tests, no model)':String(a.model||''),tier:isVerifyW?'':String(a.cost_tier||''),count:0,host:String(host||'?')};
      if(isWorker||recs[k])rec(host||'?').pools.push(p); else other.push(p);
    }
    p.count++;
  }
  // /v1/agents unavailable: derive the worker hosts from the running claims so
  // the operator still sees which hosts are doing what.
  if(degraded){
    for(const j of jobs){
      const parts=(j.claimed_by||'').split(':');
      if(parts[2]!=='zeroclaw')continue;
      const h=rec(parts[3]||'?'); h.total++; h.busy++; h.jobs.push(j);
    }
  }
  const list=Object.values(recs);
  for(const h of list)h.health=hostHealth(h);
  return {list,other,degraded,pools:Object.keys(poolIdx).length,instances:agents.length};
}
// GET /v1/hosts carries the agent pools per host (DSH-11, operator 2026-11-07): rebuild the agent list
// buildFleetModel reads, so the snapshot needs no /v1/agents fetch. Null when the bus does not serve the
// pools (an older bus): the snapshot then fetches /v1/agents as before.
function fleetAgentsFromHosts(feed){
  if(!feed||typeof feed!=='object'||!Array.isArray(feed.agent_pools))return null;
  const out=[];
  const add=(host,p)=>{
    if(!p||typeof p!=='object')return;
    const n=Math.min(Math.max(0,Math.floor(Number(p.count)||0)),512);
    const inst=Array.isArray(p.instances)?p.instances:[];
    const kind=String(p.kind||'?'),h=String(host||'?');
    for(let i=0;i<n;i++){
      const x=inst[i]&&typeof inst[i]==='object'?inst[i]:{};
      out.push({urn:String(x.urn||('urn:agent:'+kind+':'+h+':pool-'+i)),kind,host:h,model:String(p.model||''),cost_tier:String(p.tier||''),
        metadata:{build_busy:typeof x.build_busy==='string'?x.build_busy:'',disk_full:typeof x.disk_full==='string'?x.disk_full:''}});
    }
  };
  for(const h of (Array.isArray(feed.hosts)?feed.hosts:[]))for(const p of (h&&Array.isArray(h.pools)?h.pools:[]))add(h.host,p);
  for(const p of feed.agent_pools)add(p&&p.host,p);
  for(const a of (feed.offline_agents||[]))out.push(a);
  return out;
}
// System mounts (/boot, /efi, /run…) are 1–2 GB by design: never a disk alarm.
function isSysMount(m){return /^\/boot(\/efi)?$|^\/efi$|^\/sys|^\/run/.test(String(m||''));}
// Health is ONE word per host: ok / warn / crit / stale / unknown, with the
// reasons kept for the title. Thresholds match the old per-panel colours
// (disk <5 GB red, <10 GB amber; RAM 90/95; CPU 95; GPU 85/90 °C; heartbeat 30/60 s).
function hostHealth(h){
  const s=h&&h.sys; const out={level:'ok',reasons:[]};
  if(!s){ out.level=(h&&h.total)?'ok':'unknown'; out.reasons.push('no system watcher'); return out; }
  const crit=m=>{out.level='crit';out.reasons.push(m);};
  const warn=m=>{if(out.level!=='crit')out.level='warn';out.reasons.push(m);};
  const age=Number(s.age_s);
  if(s.stale||age>60){out.level='stale';out.reasons.push(`heartbeat ${Math.round(age)}s ago`);return out;}
  if(age>30)warn(`heartbeat ${Math.round(age)}s ago`);
  const plugins=s.metadata&&s.metadata.plugins||{};
  if(plugins.storage){
    const entry=plugins.storage;
    if(!entry.ok)warn(entry.error||'Storage probe unavailable');
    for(const a of (entry.data&&entry.data.alerts||[])){
      if(a.level==='crit')crit(a.text);else if(a.level==='warn')warn(a.text);
    }
    return out;
  }
  const vols=Array.isArray(s.volumes)?s.volumes:[];
  for(const v of vols){
    if(!v||isSysMount(v.mount)||v.free_gb==null)continue;
    const f=Number(v.free_gb);
    if(f<5)crit(`${v.mount} ${f.toFixed(1)} GB free`); else if(f<10)warn(`${v.mount} ${f.toFixed(1)} GB free`);
  }
  if(!vols.length&&s.srv_free_gb!=null){
    const f=Number(s.srv_free_gb);
    if(f<10)crit(`${f.toFixed(1)} GB free`); else if(f<25)warn(`${f.toFixed(1)} GB free`);
  }
  if(s.ram_used_pct!=null){ if(s.ram_used_pct>=95)crit(`RAM ${Math.round(s.ram_used_pct)}%`); else if(s.ram_used_pct>=90)warn(`RAM ${Math.round(s.ram_used_pct)}%`); }
  if(s.cpu_used_pct!=null&&s.cpu_used_pct>=95)warn(`CPU ${Math.round(s.cpu_used_pct)}%`);
  for(const g of (Array.isArray(s.gpus_runtime)?s.gpus_runtime:[])){
    if(!g||g.temp_c==null)continue;
    if(g.temp_c>=90)crit(`${accelShort(g.name)} ${Math.round(g.temp_c)}°C`); else if(g.temp_c>=85)warn(`${accelShort(g.name)} ${Math.round(g.temp_c)}°C`);
  }
  return out;
}
// Worst (least free) data volume for the one-line disk gauge.
function worstVolume(s){
  let w=null;
  for(const v of (Array.isArray(s&&s.volumes)?s.volumes:[])){
    if(!v||isSysMount(v.mount)||v.free_gb==null)continue;
    if(!w||Number(v.free_gb)<Number(w.free_gb))w=v;
  }
  return w;
}
function accelShort(name){
  return String(name||'').replace(/NVIDIA |GeForce |Radeon |AMD |Intel |Generation|\(TM\)|\(R\)/g,'').replace(/\s+/g,' ').trim().slice(0,22)||'GPU';
}
// Per-device accelerator chips: GPU (runtime metrics when the watcher reports
// them, else the static spec) and an NPU chip when the host has one. The row
// WRAPS (flex-wrap) — chips are never clipped with an ellipsis; the full
// device name lives in the title. Amber/red here mean load/heat, not vendor.
function accelChips(s){
  if(!s)return '';
  const rt=Array.isArray(s.gpus_runtime)?s.gpus_runtime:[];
  const specs=Array.isArray(s.gpus)?s.gpus:[];
  // Static spec fallback: lspci lines include non-display PCI devices (shared SRAM, etc.), so keep
  // only display-class entries and reduce "00:02.0 VGA ...: Intel Corporation Arrow Lake-S [Intel Graphics]" to its device name.
  const specName=g=>{
    const raw=String((g&&(g.name||g.lspci))||'');
    if(g&&g.name&&!/^[0-9a-f]{2}:[0-9a-f]{2}\.[0-9a-f]\s/i.test(raw))return raw;
    if(!/\s(VGA compatible controller|3D controller|Display controller):/i.test(raw))return null;
    const m=raw.match(/^\S+\s+[^:]+:\s*(.+?)\s*(\(rev [0-9a-f]+\))?$/i);
    return (m?m[1]:raw).replace(/\s*\[[^\]]*\]\s*$/,'').replace(/ Corporation| Corp\.?/g,'').trim()||null;
  };
  const list=rt.length?rt:specs.map(g=>{const n=specName(g);return n?{vendor:g&&g.vendor||(/intel/i.test(n)?'intel':/nvidia/i.test(n)?'nvidia':/amd|ati|radeon/i.test(n)?'amd':'gpu'),name:n,util_pct:null}:null;});
  const chips=[];
  for(const g of list){
    if(!g)continue;
    const util=g.util_pct==null?null:Number(g.util_pct);
    const uCls=util==null?'':util>=90?' acc-hot':util>=70?' acc-warm':'';
    const mu=g.mem_used_mib,mt=g.mem_total_mib;
    const mem=(mu!=null&&mt)?`${(mu/1024).toFixed(0)}/${(mt/1024).toFixed(0)}G`:'';
    const t=g.temp_c==null?null:Number(g.temp_c);
    const tCls=t==null?'':t>=85?' acc-hot':t>=70?' acc-warm':'';
    const full=`${g.name||g.vendor||'GPU'}${g.unified_memory?' · APU shared memory (VRAM+GTT)':''}${util==null?' · no runtime metrics':''}`;
    chips.push(`<span class="acc-chip" title="${esc(full)}">`
      +`<span class="acc-vendor">${esc(g.kind==='npu'?'NPU':String(g.vendor||'gpu').toUpperCase())}</span>`
      +`<span class="acc-name">${esc(accelShort(g.name||g.vendor||'GPU'))}</span>`
      +(util==null?'<span class="acc-util dim">—</span>':`<span class="acc-util${uCls}">${util.toFixed(0)}%</span>`)
      +(mem?`<span class="acc-mem">${mem}</span>`:'')
      +(t==null?'':`<span class="acc-temp${tCls}">${t.toFixed(0)}°</span>`)
      +`</span>`);
  }
  if(s.has_npu&&!rt.some(g=>g&&g.kind==='npu')){
    const caps=Array.isArray(s.capabilities)?s.capabilities:[];
    const intelHost=caps.includes('intel-npu')||caps.includes('openvino')||specs.some(g=>/intel/i.test(String((g&&(g.name||g.lspci))||'')));
    const nm=caps.includes('xdna')?'AMD XDNA':intelHost?'Intel NPU':'NPU';
    chips.push(`<span class="acc-chip" title="${esc(nm)} present (no runtime metrics reported)"><span class="acc-vendor">NPU</span><span class="acc-name">${esc(nm)}</span></span>`);
  }
  return chips.join('');
}
// ── end fleet model ───────────────────────────────────────────────────

function osTag(s){if(!s)return '';return s.os==='Darwin'?'🍎':(s.arch==='aarch64'||s.arch==='arm64')?'🦾':'🐧';}
const HEALTH_LABEL={ok:'ok',warn:'warn',crit:'UNHEALTHY',stale:'stale',unknown:'no watcher'};
function showOfflineHosts(){
  const el=document.getElementById('show-offline-hosts');return !!(el&&el.checked);
}
function refreshFleet(snap){
  const jobs=[...(snap.running||[]),...(snap.claimed||[])];
  const model=buildFleetModel(snap.agents,jobs,snap.hosts,showOfflineHosts());
  const kl=document.getElementById('kind-legend');if(kl&&!kl.innerHTML)kl.innerHTML=kindLegendHTML();
  for(const j of jobs)_lastJobs[j.id]=j;
  const mnsList=mnemosServersModel(snap,null,null).servers;
  if(unchanged('fleet',[model.list,model.other,model.degraded,mnsList]))return;
  const list=model.list;
  const grid=document.getElementById('workers-grid');
  const empty=document.getElementById('workers-empty');
  const totW=list.reduce((n,h)=>n+h.total,0);
  const totB=list.reduce((n,h)=>n+h.busy,0);
  const live=list.filter(h=>h.sys&&!h.sys.stale).length, stale=list.filter(h=>h.sys&&h.sys.stale).length;
  document.getElementById('workers-cnt').textContent=
    list.length?`(${list.length} hosts · ${totW} workers · ${totB} busy${model.degraded?' · degraded':''})`:'';
  document.getElementById('hosts-cnt').textContent=list.length?`${live} live · ${stale} stale`:'';
  const ac=document.getElementById('agent-count');
  if(ac)ac.textContent=`${model.pools} pools · ${model.instances} instances`;
  grid.innerHTML='';
  if(!list.length){empty.style.display='';}
  else{
    empty.style.display='none';
    // All-purpose hosts first, verify-only hosts after them (operator 2026-11-25); within
    // each group: unhealthy first, then building, then busiest, then by name.
    const rank={crit:3,warn:2,ok:1,unknown:1,stale:0};
    list.sort((a,b)=>(isVerifyOnlyHost(a)-isVerifyOnlyHost(b))||(rank[b.health.level]-rank[a.health.level])||(!!b.building-!!a.building)||((b.busy+b.vbusy)-(a.busy+a.vbusy))||a.host.localeCompare(b.host));
    // All-purpose hosts get their own cards; every verify-only host is consolidated into
    // ONE Verify block after them (operator 2026-11-25).
    const vonly=list.filter(isVerifyOnlyHost);
    for(const h of list)if(!isVerifyOnlyHost(h))grid.appendChild(hostCard(h,mnsForHost(mnsList,h.host)));
    if(vonly.length)grid.appendChild(verifyBlock(vonly));
    // Virtual host boxes for the tool families (Codex / Claude Code): styled
    // like host boxes, each names the physical host every agent/job runs on.
    if(typeof renderVirtualHostBoxes==='function')renderVirtualHostBoxes(snap,grid);
  }
  const oth=document.getElementById('agents-other');
  if(oth)oth.innerHTML=model.other.length
    ?'other agents: '+model.other.map(p=>`<span class="pool-chip"><b>${esc(p.kind)}</b>@${esc(p.host)}${p.count>1?` ×${p.count}`:''}${p.model?` <span class="dim">${esc(p.model)}</span>`:''}</span>`).join(' ')
    :'';
}
// The mnemos server (if any) that runs on a fleet host, matched by name.
function mnsForHost(servers,host){
  const hn=String(host||'').toLowerCase().split('.')[0];
  if(!hn||!Array.isArray(servers))return null;
  return servers.find(m=>{const n=String(m.name||'').toLowerCase();return n===hn||n.split(/[.\s_-]/)[0]===hn;})||null;
}
// One chip: role, version, state, memory count. Colour by state, never alone.
function mnemosHostChip(m){
  if(!m)return '';
  const bad=m.state==='down'||m.state==='unreachable';
  const cls=bad?'s-failed':(m.state==='ok'?'s-online':'s-claimed');
  const mem=m.total==null?'':' · '+m.total+' memories';
  const tip=[m.reason,m.db,m.fedStatus?'federation '+m.fedStatus:''].filter(Boolean).join(' · ');
  return `<div class="wc-mnemos" title="${esc(tip)}">mnemos ${esc(m.role)} v${esc(m.version)} · <span class="${cls}">${esc(m.state)}</span>${esc(mem)}</div>`;
}
// Group a host's jobs by process type (the kind before its first ':', e.g. review / build / verify) and the model
// label they run on; most jobs first. Each group keeps its job ids (first one opens on click).
function hostJobGroups(jobs){
  const g=new Map();
  for(const j of (jobs||[])){
    const type=String((j&&j.kind)||'?').split(':')[0]||'?';
    const label=modelRuntimeLabel(j);
    const key=type+'\u0000'+label;
    if(!g.has(key))g.set(key,{type,label,kind:j.kind,ids:[]});
    g.get(key).ids.push(j.id);
  }
  return [...g.values()].sort((a,b)=>b.ids.length-a.ids.length||a.type.localeCompare(b.type));
}
function specialHostCard(h,kind,entry){
  const card=document.createElement('div');card.className='worker-card special-host';card.setAttribute('data-host',h.host);
  const data=entry&&entry.data||{}, tb=n=>(Number(n||0)/1e12).toFixed(2)+' TB';
  const colour=state=>state==='ONLINE'?'s-online':state==='DEGRADED'?'s-claimed':'s-failed';
  const unavailable=!entry||!entry.ok?`<div class="s-claimed">${esc(entry&&entry.error||'Probe unavailable')}${entry&&entry.collected_at?' · last good '+esc(new Date(entry.collected_at*1000).toISOString()):''}</div>`:'';
  let body='';
  if(kind==='storage'){
    body=(data.alerts||[]).map(a=>`<span class="cap-chip ${a.level==='crit'?'s-failed':a.level==='warn'?'s-claimed':'dim'}">${esc(a.text)}</span>`).join(' ');
    body+=(data.pools||[]).map(p=>{
      const scrub=p.scrub||{},errors=p.error_totals||{};
      const scan=scrub.status==='in_progress'?`scrub in progress ${esc(scrub.percent??'?')}% · ETA ${esc(scrub.eta||'?')}`:
        scrub.status==='completed'?`last scrub ${Math.floor(Number(p.scrub_age_days||0))} days · ${Number(scrub.errors||0)} errors`:'scrub never completed';
      return `<div class="storage-pool"><b>${esc(p.name)}</b> <span class="${colour(p.health)}">${esc(p.health)}</span>
        <div>${tb(p.alloc)} / ${tb(p.size)} · ${Number(p.used_pct||0)}% · ${tb(p.free)} free</div>
        <progress max="100" value="${Math.max(0,Math.min(100,Number(p.used_pct)||0))}"></progress>
        <div>fragmentation ${Number(p.frag||0)}% · ${scan}</div>
        <div>errors READ ${Number(errors.read||0)} / WRITE ${Number(errors.write||0)} / CKSUM ${Number(errors.cksum||0)}</div></div>`;
    }).join('');
    body+='<div class="wc-meta">Top datasets</div>'+(data.datasets||[]).slice().sort((a,b)=>b.used-a.used).slice(0,5)
      .map(d=>`<div>${esc(d.name)} · ${tb(d.used)} · ${Number(d.compressratio||0)}×</div>`).join('');
    const arc=data.arc||{};
    body+=`<div class="wc-meta">${Number(data.snapshot_count||0)} snapshots · ARC ${(Number(arc.size||0)/1024**3).toFixed(1)} GiB · hit ${Number(arc.hit_ratio||0)}%</div>
      <div>NFS ${Number(data.nfs_clients||0)} · SMB ${Number(data.smb_clients||0)} clients</div>
      <div>${(data.disks||[]).length} disks · ${tb(data.disk_raw_bytes)} raw</div>`;
  }else{
    body='<table class="process-table"><thead><tr><th>Process</th><th>Count</th><th>Uptime</th><th>CPU / memory</th></tr></thead><tbody>'+(data.groups||[]).map(g=>{
      const status=g.running?'s-online':g.kind==='seat'&&g.expected?'s-claimed':'dim';
      const lane=['freebuff','agy'].includes(g.name)?'lane-badge lane-'+g.name:'';
      return `<tr><td><span class="${status}" title="${g.running?'running':g.expected?'expected, stopped':'stopped'}">●</span> <span class="${lane}">${esc(g.label||g.name)}</span></td>
        <td>${Number(g.count||0)}</td><td>${Math.floor(Number(g.oldest_etime_s||0)/3600)}h ${Math.floor(Number(g.oldest_etime_s||0)%3600/60)}m</td>
        <td>${Number(g.cpu_pct||0)}% / ${Number(g.rss_mb||0)} MB</td></tr>`;
    }).join('')+'</tbody></table>';
    const claude=(data.groups||[]).find(g=>g.name==='claude'&&g.kind==='agent');
    if(claude)body+=`<div>Claude sessions: ${Number(claude.count||0)} · ${(claude.cwd_basenames||[]).map(esc).join(', ')}</div>`;
  }
  // cpu / ram of the host itself (operator 2026-11-17: the storage cards must show cpu and ram like every other host)
  const sy=h.sys, sysLine=sy?`<div class="wc-gauges"><span class="wc-g"><span class="wc-gl">cpu</span>${loadBar(sy.cpu_used_pct)}</span>`
    +`<span class="wc-g"><span class="wc-gl">ram</span>${loadBar(sy.ram_used_pct)}</span></div>`
    +`<div class="wc-kv">${sy.cpu_threads?`<span>${esc(sy.cpu_threads)} threads</span>`:''}${sy.distro?`<span>${esc(sy.distro)}</span>`:''}${sy.kernel?`<span>kernel ${esc(sy.kernel)}</span>`:''}${sy.ram_gb!=null?`<span>ram ${esc(sy.ram_gb)} GB</span>`:''}${sy.load_1min!=null?`<span>load ${Number(sy.load_1min).toFixed(2)}</span>`:''}${sy.uptime_sec?`<span>up ${Math.round(sy.uptime_sec/3600)}h</span>`:''}</div>`:'';
  card.innerHTML=`<div class="wc-agent">${esc(h.host)} <span class="cap-chip">${kind==='storage'?'STORAGE':'STUDIO'}</span>${kind==='processes'?' WORKSTATION':''}${h.sys&&h.sys.stale?' <span class="dim">offline</span>':''}</div>${sysLine}${unavailable}${body}`;
  return card;
}
// A verify-only host: its workers all advertise `verify-only` (fleet-ops ncz-onboard role
// verify-only, fewer than 8 threads): it runs test suites only and holds no model slot.
function isVerifyOnlyHost(h){return !!h&&(h.vtotal||0)>0&&(h.total||0)===0;}
// The consolidated Verify block: one card, one row per verify-only host.
function verifyBlockModel(vlist){
  const rows=(vlist||[]).map(h=>({host:String(h.host||'?'),level:String((h.health&&h.health.level)||'unknown'),
    busy:h.vbusy||0,total:h.vtotal||0,building:h.building?String(h.building):'',
    reasons:(h.health&&Array.isArray(h.health.reasons))?h.health.reasons:[]}));
  return {rows,hosts:rows.length,busy:rows.reduce((n,r)=>n+r.busy,0),total:rows.reduce((n,r)=>n+r.total,0)};
}
function verifyBlock(vlist){
  const m=verifyBlockModel(vlist);
  const card=document.createElement('div');
  card.className='worker-card verify-block'+(m.busy?'':' idle');
  card.id='verify-block';
  const rows=m.rows.map(r=>`<div class="vb-row h-${esc(r.level)}" title="${esc(r.reasons.join(' · ')||'all gates ok')}">`
    +`<span class="wc-dot"></span><span class="vb-host">${esc(r.host)}</span>`
    +`<span class="vb-load">${r.busy}/${r.total}</span>`
    +`<span class="wc-health h-${esc(r.level)}">${esc(HEALTH_LABEL[r.level]||r.level)}</span>`
    +(r.building?` <span class="wc-build-badge" title="${esc(r.building)}">BUSY</span>`:'')+`</div>`).join('');
  card.innerHTML=`<div class="wc-agent"><span class="wc-vonly-badge">VERIFY</span> verify-only hosts</div>`
    +`<div class="wc-job">${m.busy}/${m.total} verify workers busy · ${m.hosts} host${m.hosts===1?'':'s'}`
    +` <span class="dim" title="verify-only hosts run test suites only: they hold no model slot">tests only</span></div>`
    +`<div class="vb-rows">${rows}</div>`;
  return card;
}
function hostCard(h,mnemos){
  const s=h.sys; const hl=h.health;
  const plugins=s&&s.metadata&&s.metadata.plugins||{};
  if(plugins.storage||(s&&Array.isArray(s.capabilities)&&s.capabilities.includes('storage')))return specialHostCard(h,'storage',plugins.storage);
  if(plugins.processes)return specialHostCard(h,'processes',plugins.processes);
  const card=document.createElement('div');
  card.className='worker-card'+(h.building?' building':(h.busy||h.vbusy?'':' idle'))+' host-'+hl.level+(isVerifyOnlyHost(h)?' verify-only':'');
  card.setAttribute('data-host',h.host);
  // one chip per job type and model, with a multiplier (operator 2026-11-11: "for each host, one line per model or
  // per type of process, with the multiplier for each"); verify chips say they hold no model slot
  const jobKinds=hostJobGroups(h.jobs).map(g=>`<button type="button" class="wc-jobchip ${kindClass(g.kind)}" data-job="${esc(g.ids[0])}" title="${esc(g.ids.map(i=>String(i).slice(0,8)).join(' '))}">${esc(g.type)}${g.ids.length>1?` ×${g.ids.length}`:''} <span class="dim">[${g.label}]</span></button>`).join(' ');
  const isUse=/^marker ncz-test-activity|hive-pool-lease-watch/.test(h.building);
  const isPipe=/^pipeline /.test(h.building), isDisk=/^disk-full /.test(h.building);
  const work=h.building
    ?`${isPipe?'in a pipeline':(isDisk?'disk full':(isUse?'in use':'build running'))} · not claiming (${esc(h.building)})`+(h.busy||h.vbusy?` · ${jobKinds}`:'')
    :(h.busy||h.vbusy?jobKinds:(h.total||h.vtotal?'all idle · waiting for work':'<span class="dim">no zeroclaw workers</span>'));
  const wv=worstVolume(s);
  const diskFree=wv?Number(wv.free_gb):(s&&s.srv_free_gb!=null?Number(s.srv_free_gb):null);
  const diskCls=diskFree==null?'':diskFree<5?'s-failed':diskFree<10?'s-claimed':'s-online';
  const gauges=s?`<span class="wc-g"><span class="wc-gl">cpu</span>${loadBar(s.cpu_used_pct)}</span>`
    +`<span class="wc-g"><span class="wc-gl">ram</span>${loadBar(s.ram_used_pct)}</span>`
    +`<span class="wc-g"><span class="wc-gl">disk</span>${diskFree==null?'<span class="dim">-</span>':`<span class="${diskCls}" title="${esc(wv?wv.mount:'/srv')}: least free data volume">${diskFree.toFixed(diskFree<10?1:0)}G free${wv?` <small class="dim">${esc(wv.mount)}</small>`:''}</span>`}</span>`
    :'<span class="dim">no system watcher on this host</span>';
  const pools=h.pools.map(p=>`<span class="pool-chip"><b>${esc(p.kind)}</b>${p.count>1?` ×${p.count}`:''}${p.model?` <span class="dim">${esc(p.model)}</span>`:''}${p.tier?` <span class="tag t-${esc(p.tier)}">${esc(p.tier)}</span>`:''}</span>`).join(' ');
  const vols=s?(Array.isArray(s.volumes)?s.volumes:[]):[];
  const volChips=vols.map(v=>{
    const used=Number(v.used_pct||0),free=Number(v.free_gb||0),total=Number(v.total_gb||0);
    const c=isSysMount(v.mount)?(used>90?'s-failed':used>75?'s-claimed':'s-online'):(free<5?'s-failed':free<10?'s-claimed':'s-online');
    return `<span class="vol-chip" title="${esc(v.mount)} — ${used.toFixed(0)}% used, ${free.toFixed(1)} GB free of ${total.toFixed(0)} GB"><span class="vol-mount">${esc(v.mount)}</span> <span class="${c}">${free.toFixed(1)}/${total.toFixed(0)}GB</span></span>`;
  }).join('');
  const caps=s?(Array.isArray(s.capabilities)?s.capabilities:[]).filter(c=>!['system','host'].includes(c)):[];
  const cpuStr=s&&s.cpu_model?`${esc(String(s.cpu_model).replace(/\s+/g,' ').replace(/Intel\(R\)|AMD |Apple /gi,''))}${s.cpu_threads?` ×${s.cpu_threads}`:''}`:(s&&s.cpu_threads?`${s.cpu_threads} threads`:'');
  const details=s?`<details class="wc-more"><summary>details</summary>
      <div class="wc-kv">${cpuStr?`<span>cpu ${cpuStr}</span>`:''}${s.distro?`<span>${esc(s.distro)}</span>`:''}${s.kernel?`<span>kernel ${esc(s.kernel)}</span>`:''}${s.ram_gb!=null?`<span>ram ${esc(s.ram_gb)} GB</span>`:''}${s.load_1min!=null?`<span>load ${Number(s.load_1min).toFixed(2)}</span>`:''}${s.uptime_sec?`<span>up ${Math.round(s.uptime_sec/3600)}h</span>`:''}${s.ip?`<span>ip ${esc(s.ip)}</span>`:''}</div>
      ${volChips?`<div class="wc-vols">${volChips}</div>`:''}
      ${caps.length?`<div class="wc-caps">${caps.map(c=>`<span class="cap-chip">${esc(c)}</span>`).join(' ')}</div>`:''}
    </details>`:'';
  card.innerHTML=`
    <div class="wc-agent"><span class="wc-dot"></span>${osTag(s)} ${esc(h.host)}${isVerifyOnlyHost(h)?' <span class="wc-vonly-badge" title="verify-only host: runs test suites only, no model slot">VERIFY-ONLY</span>':''}${h.building?` <span class="wc-build-badge" title="${esc(isUse?'a person or test is using this host':h.building)}">${isUse?'IN USE':isPipe?'PIPELINE':(isDisk?'DISK-FULL':'BUILDING')}</span>`:''}
      <span class="wc-health h-${hl.level}" title="${esc(hl.reasons.join(' · ')||'all gates ok')}">${HEALTH_LABEL[hl.level]||hl.level}</span>
      ${s?`<span class="wc-age ${s.age_s>60?'s-failed':s.age_s>30?'s-claimed':'s-online'}" title="system watcher heartbeat age">${Math.round(s.age_s)}s</span>`:''}</div>
    ${mnemosHostChip(mnemos)}
    <div class="wc-job">${h.total||h.vtotal?`${h.busy}/${h.total} model workers busy${h.vtotal?` <span class="dim" title="verify-only workers run test suites only: they hold no model slot">· verify ${h.vbusy}/${h.vtotal}</span>`:''}`:'<span class="dim">no workers</span>'}</div>
    <div class="wc-desc${h.busy||h.vbusy||h.building?'':' dim'}">${work}</div>
    ${hostEngines(h.host).map(e=>`<div class="wc-engine" style="font-size:.85em">${engineLine(e)}</div>`).join('')}
    <div class="wc-gauges">${gauges}</div>
    ${s&&(s.has_npu||(s.gpus_runtime||[]).length||(s.gpus||[]).length)?`<div class="wc-accel">${accelChips(s)}</div>`:''}
    ${pools?`<div class="wc-meta">${pools}</div>`:''}
    ${details}`;
  return card;
}




// ── work-item overview (operator 2026-11-07) ───────────────────────────
// GET /v1/cp/overview: the board numbers in ONE unit, the work item (repo, branch root), each item in
// exactly one bucket. The review-and-merge flow line and the STUCK tile read only these. A feed that
// says complete:false is shown as a lower bound ("≥ N"), never as a healthy zero. Null on a bus without
// the route (or with HIVE_CP_OVERVIEW=0): the panels then derive what they can, as before.
function ovFeed(snap){
  const f=snap&&snap.cpOverview;
  return f&&typeof f==='object'&&f.counts&&typeof f.counts==='object'?f:null;
}
function ovNum(f,k){const v=f&&f.counts?f.counts[k]:null;return typeof v==='number'&&isFinite(v)?v:0;}
function ovFmt(f,n){return (f&&f.complete===false?'≥ ':'')+String(n);}
function ovReason(f,bucket,keys){const r=f&&f.reasons&&f.reasons[bucket]&&typeof f.reasons[bucket]==='object'?f.reasons[bucket]:{};
  return keys.reduce((a,k)=>a+(typeof r[k]==='number'?r[k]:0),0);}
// Hosts running verify jobs now ("chimera 6, pegasus 5"), from the claimed/running rows.
function verifyHostsLabel(snap){
  const c={};
  for(const j of [...((snap&&snap.running)||[]),...((snap&&snap.claimed)||[])]){
    if(!isVerifyJob(j))continue;
    const h=String((j.claimed_by||'').split(':')[3]||'?').replace(/^pool-/,'');
    c[h]=(c[h]||0)+1;
  }
  const parts=Object.entries(c).sort((a,b)=>b[1]-a[1]).map(([h,n])=>h+' '+n);
  return parts.length?' · on '+parts.join(', '):'';
}
// [label, count, who acts] for the review-and-merge flow line.
function ovFlowSteps(f,mode,verifyHosts){
  const m=typeof mode==='function'?mode:()=>'?';
  return [
    ['waiting for review',ovFmt(f,ovNum(f,'waiting_for_review')),'reviewer loop: '+m('reviewer')],
    ['reviewing',ovFmt(f,ovNum(f,'reviewing')),'review jobs in flight'],
    ['fix in progress',ovFmt(f,ovNum(f,'fixing')),'author'],
    ['verifying (tests, no model)',ovFmt(f,ovNum(f,'checking')),'verifier loop: '+m('verifier')+(verifyHosts||'')],
    ['ready to merge',ovFmt(f,ovNum(f,'ready_to_merge')),'merge train: '+m('merge_train')],
    ['needs rebase',ovFmt(f,ovReason(f,'stuck',['stale_base','target_mismatch'])),'author (counted in stuck)'],
    ['merged 24 h',ovFmt(f,ovNum(f,'merged_24h')),'work items'],
  ];
}
// The STUCK tile: work items that need someone, and why the Triage Queue's own count may differ.
function ovStuckTile(f,nDL){
  const stuck=ovNum(f,'stuck'),you=ovNum(f,'needs_you');
  const pipe=ovNum(f,'waiting_for_review')+ovNum(f,'reviewing')+ovNum(f,'checking');
  const rc=f.reconcile&&typeof f.reconcile==='object'?f.reconcile:{};
  const sub=[`${ovFmt(f,you)} need you`,`${ovFmt(f,pipe)} in review pipeline`];
  if(rc.stuck_outside_triage)sub.push(`${rc.stuck_outside_triage} outside the triage queue`);
  if(nDL)sub.push(`${nDL} dead-letter`);
  if(f.complete===false)sub.push('partial: '+(Array.isArray(f.incomplete)?f.incomplete.map(String).join(', '):'?'));
  return {level:nDL?'crit':(stuck||you)?'warn':'ok',
    value:stuck?`${ovFmt(f,stuck)} stuck`:(f.complete===false?'0 stuck (partial)':'nothing stuck'),sub:sub.join(' · ')};
}
// Running or claimed jobs whose claim lease has expired: the worker stopped renewing it (DSH-08).
function leaseOverdue(jobs,now){
  return (jobs||[]).filter(j=>j&&(j.status==='running'||j.status==='claimed')&&typeof j.claim_lease_expires_at==='number'&&isFinite(j.claim_lease_expires_at)&&j.claim_lease_expires_at<now);
}
// ── end work-item overview ─────────────────────────────────────────────
// ── control plane: loops + merge lanes (docs/DOCTOR_STATUS.md) ──
// Two read-only views, all built from the shared snapshot (loadSnapshot):
//   control loops  GET /v1/cp/loops (the control-plane runner, merge_train
//                  among them); the legacy doctor and the fleet-ops merge
//                  pass are retired (/v1/hive/status serves both as
//                  {"retired": true}), so there is no derived fallback;
//   merge lanes    GET /v1/cp/lanes, else derived from the triage rows, with
//                  the mode and heartbeat of the merge_train loop.
// Every dynamic string (loop names, repos, branches, reasons) comes from the
// bus, so it is set with textContent ONLY: nothing in this block assigns
// innerHTML. Badges and modes come from fixed lists; anything else renders
// UNKNOWN. Rows live in the Triage Queue only: this block counts and names
// classes and lanes, it never lists a triage row a second time.
const CP_MODES=['off','dry_run','live'];
const CP_MODE_LABEL={off:'OFF',dry_run:'DRY-RUN',live:'LIVE',unknown:'UNKNOWN'};
const LANE_STATES=[
  ['waiting_review','waiting for review',''],
  ['blocked_tests','blocked by tests','bad'],
  ['target_mismatch','target mismatch','warn'],
  ['ready','ready','on'],
  ['merged_24h','merged 24 h','']];
function lsEl(tag,cls,text){
  const e=document.createElement(tag);
  if(cls)e.className=cls;
  if(text!==undefined&&text!==null)e.textContent=String(text);
  return e;
}
function lsBadge(b,allowed){return allowed.indexOf(b)>=0?b:'UNKNOWN';}
function lsNum(v){return typeof v==='number'&&isFinite(v)?v:null;}
function lsDur(sec){
  sec=lsNum(sec);if(sec===null||sec<0)return '?';
  if(sec<60)return Math.round(sec)+'s';
  if(sec<3600)return Math.floor(sec/60)+'m'+String(Math.round(sec%60)).padStart(2,'0')+'s';
  return Math.floor(sec/3600)+'h'+String(Math.floor((sec%3600)/60)).padStart(2,'0')+'m';
}
function lsAgo(ts,now){const t=lsNum(ts);return t===null?'never':lsDur(now-t)+' ago';}
function lsChip(text,tone,title){const c=lsEl('span','dc-chip'+(tone?' '+tone:''),text);if(title)c.title=String(title);return c;}
// A job reference is a button that opens the job's modal (jobs have no anchor).
function lsJobRef(ref){
  const r=ref&&typeof ref==='object'?ref:{};
  const id=String(r.job||'');
  const label=[r.kind,r.repo,r.branch].filter(x=>x).map(String).join(' · ')||id.slice(0,12)||'?';
  if(!/^[A-Za-z0-9._:-]{1,80}$/.test(id))return lsEl('span','',label);
  const b=lsEl('button','dc-job',label);
  b.type='button';b.title='job '+id;
  b.setAttribute('aria-label','open job '+id);
  b.onclick=()=>{api('GET','/v1/jobs/'+encodeURIComponent(id)).then(j=>showJobModal(j)).catch(()=>{});};
  return b;
}
function lsHead(card,name,host,badge,live){
  const h=lsEl('div','dc-head');
  const dot=lsEl('span','wc-dot');if(!live)dot.style.animation='none';
  h.appendChild(dot);
  h.appendChild(lsEl('span','wc-kind-badge',name));
  if(host)h.appendChild(lsEl('span','dc-host',host));
  const bd=lsEl('span','dc-badge b-'+badge.toLowerCase(),badge);
  bd.setAttribute('role','status');bd.setAttribute('aria-label',name+' status '+badge);
  h.appendChild(bd);
  card.appendChild(h);
}
// ── control loops ──
// A mode is exactly off | dry_run | live. The daemon vocabulary (apply,
// dry-run, shadow, on) maps onto it; anything else is unknown.
function cpMode(v){
  const s=String(v??'').toLowerCase().replace(/-/g,'_').trim();
  if(s==='apply'||s==='on')return 'live';
  if(s==='shadow'||s==='dryrun')return 'dry_run';
  return CP_MODES.indexOf(s)>=0?s:'unknown';
}
function cpLoopsModel(snap,now){
  const feed=snap&&snap.cpLoops&&typeof snap.cpLoops==='object'?snap.cpLoops:null;
  if(feed&&Array.isArray(feed.loops)){
    const loops=feed.loops.filter(l=>l&&typeof l==='object').slice(0,24).map(l=>{
      const hb=lsNum(l.heartbeat_at);const age=hb===null?null:Math.max(0,now-hb);
      const stale=lsNum(l.stale_after_sec)??120;
      return {loop:String(l.loop||'?').slice(0,40),mode:cpMode(l.mode),host:String(l.host||''),hb_age:age,stale:age===null||age>stale,
        phase:String(l.phase||''),current:l.current&&typeof l.current==='object'?l.current:null,since:lsNum(l.since),
        actions_1h:lsNum(l.actions_1h),errors_1h:lsNum(l.errors_1h),why:String(l.why||''),
        // the store's action budget (2026-11-12: the loops table and the store table were merged into one)
        used:lsNum(l.actions_in_window),budget:lsNum(l.actions_per_hour),unconfigured:l.configured===false};
    });
    return {loops,writable:feed.writable===true,source:'/v1/cp/loops',derived:false};
  }
  // No /v1/cp/loops: the control-plane runner is the only source of loop
  // rows. The legacy doctor (2026-11-08) and the fleet-ops merge pass
  // (2026-11-25) are retired, so nothing is derived from /v1/hive/status.
  return {loops:[],writable:false,source:'unavailable (no /v1/cp/loops)',derived:true};
}
// Mode changes are an operator action: confirm, then PUT /v1/cp/loops/{loop}.
// The control exists only when the bus served /v1/cp/loops with writable:true.
async function cpSetMode(loop,sel,prev){
  const mode=String(sel.value||'');
  if(CP_MODES.indexOf(mode)<0||mode===prev)return;
  if(!confirm('Set control loop '+loop+' from '+(CP_MODE_LABEL[prev]||prev)+' to '+CP_MODE_LABEL[mode]+'?')){sel.value=prev;return;}
  sel.disabled=true;
  try{
    await api('PUT','/v1/cp/loops/'+encodeURIComponent(loop),{mode,actor:_myUrn||undefined,reason:'dashboard operator'});
    scheduleRefresh(0);
  }catch(e){alert('Mode change refused: '+String(e&&e.message||e));sel.value=prev;}
  finally{sel.disabled=false;}
}
function renderLoopsTable(m,now){
  const tbl=lsEl('table','cp-tbl');tbl.id='cp-tbl';
  const thead=lsEl('thead');const hr=lsEl('tr');
  const hasBudget=m.loops.some(l=>(l.used!==null&&l.used!==undefined)||(l.budget!==null&&l.budget!==undefined));
  for(const h of ['loop','mode','heartbeat','now','1h'])hr.appendChild(lsEl('th','',h));
  if(hasBudget)hr.appendChild(lsEl('th','','budget'));
  if(m.writable)hr.appendChild(lsEl('th','','control'));
  thead.appendChild(hr);tbl.appendChild(thead);
  const tb=lsEl('tbody');
  for(const l of m.loops){
    const tr=lsEl('tr','cp-row m-'+l.mode+(l.stale?' cp-stale':''));
    tr.setAttribute('data-loop',l.loop);
    const name=lsEl('td','cp-name');
    const dot=lsEl('span','wc-dot');if(l.stale||l.mode==='off')dot.style.animation='none';
    name.appendChild(dot);name.appendChild(lsEl('span','',l.loop));
    if(l.host)name.appendChild(lsEl('span','dc-host',' '+l.host));
    if(l.unconfigured)name.appendChild(lsEl('span','dim',' (unconfigured)'));
    tr.appendChild(name);
    const md=lsEl('td');const badge=lsEl('span','cp-mode m-'+l.mode,CP_MODE_LABEL[l.mode]||'UNKNOWN');
    badge.setAttribute('role','status');badge.setAttribute('aria-label',l.loop+' mode '+(CP_MODE_LABEL[l.mode]||'UNKNOWN'));
    md.appendChild(badge);tr.appendChild(md);
    const hb=lsEl('td','cp-hb'+(l.stale?' s-failed':' s-online'),l.hb_age===null?'never':lsDur(l.hb_age)+' ago');
    hb.title=l.stale?'stale: '+(l.why||'no fresh heartbeat'):'heartbeat age';
    tr.appendChild(hb);
    const nowc=lsEl('td','cp-now');
    nowc.appendChild(lsEl('span',l.stale?'dc-why':'dc-now',l.phase||(l.mode==='off'?'off':'')));
    if(!l.stale&&l.since!==null)nowc.appendChild(lsEl('span','dim',' for '+lsDur(now-l.since)));
    if(l.current){nowc.appendChild(lsEl('span','dim',' → '));nowc.appendChild(lsJobRef(l.current));}
    if(l.badge)nowc.appendChild(lsEl('span','dc-badge b-'+String(l.badge).toLowerCase(),l.badge));
    tr.appendChild(nowc);
    tr.appendChild(lsEl('td','cp-1h dim',(l.actions_1h===null&&l.errors_1h===null)?'—':((l.actions_1h??'?')+' act · '+(l.errors_1h??'?')+' err')));
    if(hasBudget){
      const bu=lsEl('td','cp-budget',(l.used===null||l.used===undefined)&&(l.budget===null||l.budget===undefined)?'—':`${l.used??0}/${l.budget??0}`);
      bu.title='actions in the budget window / actions per hour';
      tr.appendChild(bu);
    }
    if(m.writable){
      const td=lsEl('td','cp-ctl');
      if(/^[A-Za-z0-9._-]{1,40}$/.test(l.loop)&&l.mode!=='unknown'){
        const sel=lsEl('select','cp-select');
        sel.setAttribute('aria-label','mode of control loop '+l.loop);
        for(const o of CP_MODES){const op=lsEl('option','',CP_MODE_LABEL[o]);op.value=o;if(o===l.mode)op.selected=true;sel.appendChild(op);}
        sel.value=l.mode;
        sel.onchange=()=>cpSetMode(l.loop,sel,l.mode);
        td.appendChild(sel);
      }
      tr.appendChild(td);
    }
    tb.appendChild(tr);
  }
  tbl.appendChild(tb);
  return tbl;
}

// The live mode of each control loop, so a recorded-but-not-executed decision of a LIVE loop is
// never labelled DRY-RUN (operator 2026-11-06: 'the dashboard is still showing Dry Run').
let _cpLoopModes=Object.create(null);
function refreshControlLoops(snap){
  const grid=document.getElementById('cp-loops');
  if(!grid)return;
  const now=Date.now()/1000;
  const m=cpLoopsModel(snap,now);
  _cpLoopModes=Object.create(null);for(const l of m.loops)_cpLoopModes[String(l.loop)]=l.mode;
  const cnt=document.getElementById('cp-cnt');
  const live=m.loops.filter(l=>l.mode==='live').length,dry=m.loops.filter(l=>l.mode==='dry_run').length,off=m.loops.filter(l=>l.mode==='off').length;
  const stale=m.loops.filter(l=>l.stale).length;
  if(cnt)cnt.textContent=m.loops.length?`${m.loops.length} reporting${stale?` · ${stale} stale`:''}${m.derived?' · derived':''}`:'';
  const summaryEl=document.getElementById('cp-summary');
  if(summaryEl)summaryEl.textContent=m.loops.length?` · ${live} acting${dry?` · ${dry} not acting`:''}${off?` · ${off} off`:''}`:'';
  const cards=[];
  if(m.loops.length)cards.push(renderLoopsTable(m,now));
  else{const e=lsEl('div','dim','control-plane status unavailable (GET /v1/hive/status failed, no /v1/cp/loops)');e.id='cp-loops-none';cards.push(e);}
  const st=snap&&snap.status&&typeof snap.status==='object'?snap.status:null;
  // legacy zc-doctor retired 2026-11-08 (operator): no doctor drill-down card
  if(m.derived&&m.loops.length){const n=lsEl('div','dim cp-note','derived from '+m.source+' · the mode control appears when the bus serves /v1/cp/loops');n.id='cp-note';cards.push(n);}
  lsMount(grid,cards);
}
// ── merge lanes ──
// The lane state of a triage row (used when /v1/cp/lanes is absent).
function laneState(t){
  const cat=String(t&&t.category||''),reason=String(t&&t.reason||'');
  if(cat==='merge_ready')return 'ready';
  if(reason==='merge_pass_blocked_conflict'||cat==='stale_base')return 'target_mismatch';
  if(reason.indexOf('merge_pass_blocked_')===0)return 'blocked_tests';
  if(cat==='new'||cat==='re_review'||cat==='code_change'||cat==='verifying')return 'waiting_review';
  return null;
}
function emptyLane(repo){
  return {lane:String(repo||'?'),repo:String(repo||'?'),target:'',apply:false,mode:'unknown',hb_age:null,live:false,why:'',
    last_pass:null,base_suite:null,current:null,counts:{waiting_review:0,blocked_tests:0,target_mismatch:0,ready:0,merged_24h:0},
    candidates:[],hours:new Array(24).fill(0),per_hour:0,blocker:null};
}
function normLane(l,now){
  const L=emptyLane(l.repo||l.lane);
  L.lane=String(l.lane||l.repo||'?');L.target=String(l.target||'');
  L.apply=l.apply===true;L.mode=cpMode(l.mode||(L.apply?'live':'dry_run'));
  const hb=lsNum(l.heartbeat_at);L.hb_age=hb===null?null:Math.max(0,now-hb);
  L.live=L.hb_age!==null&&L.hb_age<=(lsNum(l.stale_after_sec)??600);
  L.why=L.live?'':(L.hb_age===null?'no heartbeat':'no heartbeat for '+lsDur(L.hb_age));
  L.last_pass=l.last_pass&&typeof l.last_pass==='object'?l.last_pass:null;
  L.base_suite=l.base_suite&&typeof l.base_suite==='object'?l.base_suite:null;
  L.current=l.current&&typeof l.current==='object'?l.current:null;
  const c=l.counts&&typeof l.counts==='object'?l.counts:{};
  for(const [k] of LANE_STATES)L.counts[k]=lsNum(c[k])??0;
  L.candidates=(Array.isArray(l.candidates)?l.candidates:[]).filter(x=>x&&typeof x==='object').slice(0,50);
  const tp=l.throughput&&typeof l.throughput==='object'?l.throughput:{};
  const hrs=Array.isArray(tp.hours)?tp.hours.slice(-24).map(x=>lsNum(x)??0):[];
  L.hours=hrs.length?hrs:L.hours;L.per_hour=lsNum(tp.merged_per_hour)??(L.counts.merged_24h/24);
  L.blocker=l.blocker&&typeof l.blocker==='object'?l.blocker:null;
  return L;
}
function lanesModel(snap,now){
  const feed=snap&&snap.cpLanes&&typeof snap.cpLanes==='object'?snap.cpLanes:null;
  if(feed&&Array.isArray(feed.lanes)){
    const lanes=feed.lanes.filter(l=>l&&typeof l==='object').slice(0,24).map(l=>normLane(l,now));
    lanes.sort((a,b)=>(!!b.blocker-!!a.blocker)||a.repo.localeCompare(b.repo));
    return {lanes,source:'/v1/cp/lanes',derived:false,live:true,why:'',badge:''};
  }
  // Derived lanes (no /v1/cp/lanes): the merge_train loop is the merger
  // (operator 2026-11-25); its mode and heartbeat stand for every lane.
  const train=snap&&snap.cpLoops&&Array.isArray(snap.cpLoops.loops)?(snap.cpLoops.loops.find(x=>x&&x.loop==='merge_train')||{}):{};
  const trainMode=String(train.mode||'');
  const trainHb=lsNum(train.heartbeat_age_sec!==undefined?train.heartbeat_age_sec:train.hb_age);
  const trainLive=trainHb!==null&&!train.stale;
  const lanes=Object.create(null);
  const lane=repo=>{
    const k=String(repo||'?');
    if(lanes[k])return lanes[k];
    const L=emptyLane(k);
    L.apply=trainMode==='live';
    L.mode=cpMode(trainMode);
    L.hb_age=trainHb;L.live=trainLive;L.why=trainLive?'':'merge_train loop not reporting';
    L.last_pass=null;
    return (lanes[k]=L);
  };
  const rows=snap&&snap.triage&&Array.isArray(snap.triage.rows)?snap.triage.rows:[];
  for(const j of rows){
    const t=j&&j.triage;if(!t)continue;
    const s=laneState(t);if(!s)continue;
    const L=lane(j.repo||j.project);
    const res=j.result&&typeof j.result==='object'?j.result:{};
    const tgt=(res.merge_ready&&typeof res.merge_ready==='object'&&res.merge_ready.target)||j.base_branch||'';
    if(tgt&&!L.target)L.target=String(tgt);
    L.counts[s]++;
    if(L.candidates.length<50)L.candidates.push({job:String(j.id||''),kind:String(j.kind||''),branch:String(j.head_branch||''),state:s,
      reason:String(t.sub||t.reason||''),owner:String(t.owner||''),human:'',since:lsNum(t.since),escalate_at:null});
    if(s==='blocked_tests'||s==='target_mismatch'){
      const cls=String(t.reason||'').replace(/^merge_pass_blocked_/,'')||(s==='target_mismatch'?'conflict':'other');
      const since=lsNum(t.since);
      if(!L.blocker||(since??Infinity)<(lsNum(L.blocker.since)??Infinity)){
        L.blocker={class:cls,reason:tqDecisionText(t)||String(t.why||t.sub||''),owner:String(t.owner||'operator'),human:'',since,job:String(j.id||'')};
      }
    }
  }
  // merged_24h stays 0 here: only the train's own feed (/v1/cp/lanes) knows what it merged
  const list=Object.values(lanes);
  for(const L of list)L.per_hour=L.counts.merged_24h/24;
  list.sort((a,b)=>(!!b.blocker-!!a.blocker)||a.repo.localeCompare(b.repo));
  return {lanes:list,source:rows.length?'/v1/hive/triage (no /v1/cp/lanes)':'unavailable',derived:true,
    live:trainLive,why:trainLive?'':'merge_train loop not reporting',badge:''};
}
function renderLane(L,now){
  const total=LANE_STATES.reduce((n,[k])=>n+(L.counts[k]||0),0);
  // a blocker on a lane that merged in the last hour is a warning on its rows, not a lane stop
  const warnOnly=!!(L.blocker&&L.blocker.lane_flowing===true);
  const card=lsEl('div','lane-card lane-'+L.mode+(L.blocker&&!warnOnly?' lane-blocked':'')+(L.live?'':' lane-stale'));
  card.id='lane-'+String(L.lane).replace(/[^A-Za-z0-9_-]/g,'_').slice(0,60);
  card.tabIndex=0;
  card.setAttribute('data-lane',L.lane);
  const head=lsEl('div','dc-head');
  const dot=lsEl('span','wc-dot');if(!L.live)dot.style.animation='none';
  head.appendChild(dot);
  head.appendChild(lsEl('span','lane-repo',L.repo));
  head.appendChild(lsEl('span','dim','→'));
  head.appendChild(lsEl('span','lane-target'+(L.target?'':' dim'),L.target||'target unknown'));
  const modeLabel=L.mode==='live'?'APPLY':(L.mode==='dry_run'?'MANUAL MERGE':(L.mode==='off'?'OFF':'UNKNOWN'));
  const bd=lsEl('span','dc-badge b-'+modeLabel.toLowerCase().replace(/[^a-z0-9]+/g,'-'),modeLabel);
  bd.setAttribute('role','status');bd.setAttribute('aria-label','lane '+L.lane+' '+modeLabel);
  head.appendChild(bd);
  head.appendChild(lsChip('heartbeat '+(L.hb_age===null?'never':lsDur(L.hb_age)+' ago'),L.live?'':'bad',L.why||''));
  if(L.last_pass)head.appendChild(lsChip('last pass '+lsAgo(L.last_pass.at,now)+' took '+lsDur(L.last_pass.duration_sec)));
  if(L.base_suite){
    const bs=L.base_suite;const res=String(bs.result||'unknown');
    head.appendChild(lsChip('base suite '+res+(bs.sha?' @ '+String(bs.sha).slice(0,10):'')+(bs.cached?' (cached)':''),res==='green'?'on':(res==='red'?'bad':'')));
  }
  card.appendChild(head);
  // compact by default: one row per lane, the bar/chips/throughput behind "details"
  const laneBody=lsEl('details','lane-body');laneBody.appendChild(lsEl('summary','','details'));
  laneBody.setAttribute('data-keep','lane:'+String(L.lane).slice(0,80));
  // candidates by state: a segmented bar (never colour alone: the chips below carry the words)
  const bar=lsEl('div','lane-bar');bar.setAttribute('role','img');
  bar.setAttribute('aria-label','candidates: '+LANE_STATES.map(([k,label])=>label+' '+(L.counts[k]||0)).join(', '));
  if(total){for(const [k] of LANE_STATES){const n=L.counts[k]||0;if(!n)continue;const seg=lsEl('span','seg seg-'+k);seg.style.flexGrow=String(n);seg.title=k.replace(/_/g,' ')+' '+n;bar.appendChild(seg);}}
  else bar.appendChild(lsEl('span','seg seg-none dim','no candidates'));
  laneBody.appendChild(bar);
  const row=lsEl('div','dc-row');
  for(const [k,label,tone] of LANE_STATES){const n=L.counts[k]||0;row.appendChild(lsChip(label+' '+n,n?tone:'off'));}
  laneBody.appendChild(row);
  // throughput: merged per hour over the last 24 h, with the hourly buckets as a sparkline
  const tp=lsEl('div','dc-line lane-tp');
  tp.appendChild(lsEl('span','',(L.counts.merged_24h?'throughput '+(Math.round(L.per_hour*100)/100)+' /h':'nothing merged in 24 h')+(L.mode==='dry_run'&&L.counts.ready?' · ready rows wait for a person to merge (no auto-merge on this lane)':'')));
  const spark=lsEl('span','lane-spark');spark.setAttribute('aria-hidden','true');
  const mx=Math.max(1,...L.hours);
  for(const h of L.hours){const i=lsEl('i');i.style.height=Math.max(8,Math.round(100*h/mx))+'%';if(!h)i.className='z';spark.appendChild(i);}
  tp.appendChild(spark);
  laneBody.appendChild(tp);
  if(L.current){
    const c=L.current;const line=lsEl('div','dc-line');
    line.appendChild(lsEl('span','dc-now',String(c.step||'working')));
    line.appendChild(lsEl('span','dim',' for '+lsDur(now-(lsNum(c.since)??now))+' → '));
    line.appendChild(lsJobRef(c));
    laneBody.appendChild(line);
  }
  // the blocking reason with its owner
  const b=L.blocker;
  if(b){
    const line=lsEl('div','dc-line lane-blocker');
    const aff=lsNum(b.affected);
    const scope=aff!==null?' ('+aff+(aff===1?' row':' rows')+')':'';
    line.appendChild(lsEl('span','lane-blk',(warnOnly?'⚠ warning: ':'⛔ blocked: ')+String(b.class||'other')+scope+(warnOnly?' · lane still merging':'')));
    line.appendChild(lsEl('span','',' → '+String(b.owner||'operator')+(b.human?' '+String(b.human):'')+(lsNum(b.since)!==null?' · since '+lsDur(now-b.since)+' ago':'')));
    if(b.reason)line.appendChild(lsEl('span','dim',' · '+String(b.reason)));
    if(b.job){line.appendChild(lsEl('span','dim',' '));line.appendChild(lsJobRef({job:b.job}));}
    laneBody.appendChild(line);
  }else if(total){
    laneBody.appendChild(lsEl('div','dc-line dim','no blocker'));
  }
  // candidates (one line per job; the Triage Queue holds the full card)
  const cands=Array.isArray(L.candidates)?L.candidates:[];
  if(cands.length){
    const det=lsEl('details');
    det.appendChild(lsEl('summary','',`candidates (${cands.length})`));
    const ol=lsEl('ol');
    for(const c of cands){
      const li=lsEl('li','',String(c.state||'?').replace(/_/g,' ')+' · ');
      li.appendChild(lsJobRef({job:c.job,kind:c.kind,branch:c.branch}));
      li.appendChild(lsEl('span','dim',(c.reason?' · '+String(c.reason):'')+(c.owner?' · owner '+String(c.owner)+(c.human?' '+String(c.human):''):'')));
      ol.appendChild(li);
    }
    det.appendChild(ol);laneBody.appendChild(det);
  }
  card.appendChild(laneBody);
  return card;
}
// REVIEW AND MERGE: one line for the whole path a delivery takes, in plain
// words: waiting for review -> reviewing -> approved -> merged. Counts come
// from the triage rows; who acts (reviewer loop, merge train) and its mode come
// from the control loops.
function reviewMergeFlow(snap){
  const rows=snap&&snap.triage&&Array.isArray(snap.triage.rows)?snap.triage.rows:[];
  const n={};for(const j of rows){const c=j&&j.triage&&j.triage.category;if(c)n[c]=(n[c]||0)+1;}
  const loops=snap&&snap.cpLoops&&Array.isArray(snap.cpLoops.loops)?snap.cpLoops.loops:[];
  const mode=k=>{const l=loops.find(x=>x&&x.loop===k);return l?cpMode(l.mode):'?';};
  // The bus's work-item overview is the one source when it serves it (every step counts work items).
  const ov=typeof ovFeed==='function'?ovFeed(snap):null;
  if(ov)return ovFlowSteps(ov,mode,verifyHostsLabel(snap));
  // The merge lanes are the source of truth for waiting/ready/rebase: merge-ready
  // and lane-bound rows are not all triage rows, so counting triage alone showed
  // 0 ready to merge while the lane cards listed dozens.
  const lm=lanesModel(snap,Date.now()/1000).lanes;
  const ls=k=>lm.reduce((a,L)=>a+((L.counts&&L.counts[k])||0),0);
  const haveLanes=lm.length>0;
  const waiting=haveLanes?ls('waiting_review'):(n.new||0)+(n.re_review||0);
  const ready=haveLanes?ls('ready'):(n.merge_ready||0);
  const rebase=haveLanes?ls('target_mismatch'):(n.stale_base||0);
  const steps=[
    ['waiting for review',waiting,'reviewer loop: '+mode('reviewer')],
    ['reviewing',n.reviewing||0,'review jobs in flight'],
    ['fix in progress',n.code_change||0,'author'],
    ['verifying (tests, no model)',n.verifying||0,'verifier loop: '+mode('verifier')+verifyHostsLabel(snap)],
    ['ready to merge',ready,'merge train: '+mode('merge_train')],
    ['needs rebase',rebase,'author']
  ];
  return steps;
}
function renderReviewMergeFlow(host,steps){
  while(host.firstChild)host.removeChild(host.firstChild);
  steps.forEach((st,i)=>{
    if(i)host.appendChild(lsEl('span','dim',' → '));
    const sp=lsEl('span','rm-step','');
    sp.appendChild(lsEl('b','',String(st[1])));
    sp.appendChild(lsEl('span','',' '+st[0]+' '));
    sp.appendChild(lsEl('span','dim',st[2]));
    host.appendChild(sp);
  });
}
function refreshMergePass(snap){
  const grid=document.getElementById('merge-lanes');
  if(!grid)return;
  const now=Date.now()/1000;
  const flow=document.getElementById('merge-flow');
  if(flow)renderReviewMergeFlow(flow,reviewMergeFlow(snap));
  const m=lanesModel(snap,now);
  const cnt=document.getElementById('merge-cnt');
  if(cnt)cnt.textContent=m.lanes.length?`(${m.lanes.length} lane${m.lanes.length===1?'':'s'}${m.derived?' · derived':''})`:'';
  const cards=m.lanes.map(L=>renderLane(L,now));
  if(!cards.length){
    const e=lsEl('div','dim lane-empty',m.source==='unavailable'
      ?'merge train status unavailable (GET /v1/cp/lanes failed)'
      :'no merge candidates on the board'+(m.derived&&!m.live&&m.why?' · merge train: '+m.why:''));
    e.id='lane-none';cards.push(e);
  }else if(m.derived){
    const n=lsEl('div','dim lane-note','derived from '+m.source+(m.live?'':(m.why?' · merge train: '+m.why:'')));
    n.id='lane-note';cards.push(n);
  }
  lsMount(grid,cards);
}
function lsMount(grid,cards){
  // Keep a card's <details> open across refreshes.
  const open=Object.create(null);
  for(const c of Array.from(grid.children||[])){
    const ds=c.querySelectorAll?c.querySelectorAll('details'):[];
    open[c.id]=Array.from(ds).map(d=>!!d.open);
    if(c.tagName&&String(c.tagName).toLowerCase()==='details')open[c.id]=[!!c.open].concat(open[c.id]);
  }
  while(grid.firstChild)grid.removeChild(grid.firstChild);
  for(const c of cards){
    const was=open[c.id];
    if(was){
      let i=0;
      if(c.tagName&&String(c.tagName).toLowerCase()==='details'){if(was[0])c.open=true;i=1;}
      if(c.querySelectorAll)Array.from(c.querySelectorAll('details')).forEach((d,k)=>{if(was[i+k])d.open=true;});
    }
    grid.appendChild(c);
  }
}
// ── end control plane ───────────────────────────────────────────────────
// ── control plane panel: loops + decisions ──
// A read-only panel above the Triage Queue. It shows when the bus serves
// GET /v1/cp/loops or GET /v1/cp/decisions (store_present: true); setting
// window.HIVE_DASHBOARD_CP_PANEL='0' hides it (checked once at snapshot time;
// nothing ever set the old opt-in flag, so the panel never showed: audit
// 2026-11-11, M23). The Control loops panel below
// shows the runner's loops (the doctor and the merge pass are retired);
// this panel shows the control-plane's OWN bookkeeping from the store, which
// only exists once the runner ticks it.
//   loops      mode badge, actions in the window / budget, heartbeat age
//              (stale when it is past three ticks — the runner's interval is
//              60 s; loops at `off` tick only when set, so their heartbeat
//              goes quiet by design) and the last tick of the store;
//   decisions  the newest 25 rows: time, loop, job short id, rule, action,
//              tier and a dry-run badge; a row click opens the decision's
//              inputs/outcome JSON in the job modal (title + raw sections).
// Read-only: no writes, no new endpoints, no fetches of its own (the feeds
// are in the shared snapshot). Every dynamic string comes from the bus, so
// it is set with textContent ONLY: nothing in this block assigns innerHTML.
// The block is self-contained (its own `cpd*` helpers) so the tests can run
// it in isolation; it only shares `showJobModal` with the rest of the page.
const CPD_STALE_TICKS=3;
const CPD_TICK_SEC=60;
const CPD_MAX_DECISIONS=25;
function cpdNum(v){return typeof v==='number'&&isFinite(v)?v:null;}
function cpdDur(sec){
  sec=cpdNum(sec);if(sec===null||sec<0)return '?';
  if(sec<60)return Math.round(sec)+'s';
  if(sec<3600)return Math.floor(sec/60)+'m'+String(Math.round(sec%60)).padStart(2,'0')+'s';
  return Math.floor(sec/3600)+'h'+String(Math.floor((sec%3600)/60)).padStart(2,'0')+'m';
}
function cpdAgo(ts,now){const t=cpdNum(ts);return t===null?'never':cpdDur(now-t)+' ago';}
function cpdEl(tag,cls,text){
  const e=document.createElement(tag);
  if(cls)e.className=cls;
  // a badge element is a child, never its own string (the mode / tier cells printed "[object HTMLSpanElement]")
  if(text!==undefined&&text!==null){if(typeof text==='object'&&typeof text.appendChild==='function')e.appendChild(text);else e.textContent=String(text);}
  return e;
}
const CPD_MODES=['off','dry_run','live'];
const CPD_MODE_LABEL={off:'OFF',dry_run:'DRY-RUN',live:'LIVE',unknown:'UNKNOWN'};
function cpdMode(v){
  const s=String(v??'').toLowerCase().replace(/-/g,'_').trim();
  return CPD_MODES.indexOf(s)>=0?s:'unknown';
}
function cpdModeLabel(v){
  const s=String(v??'').toLowerCase().replace(/-/g,'_').trim();
  return CPD_MODES.indexOf(s)>=0?CPD_MODE_LABEL[s]:'UNKNOWN';
}
function cpdRel(ts){if(!ts)return '';const d=(Date.now()/1000-ts);if(d<60)return Math.round(d)+'s ago';if(d<3600)return Math.round(d/60)+'m ago';return Math.round(d/3600)+'h ago';}
function cpPanelModel(snap,flags,now){
  const f=flags&&typeof flags==='object'?flags:{};
  // the snapshot key is `cpPanel` (loadSnapshot); `cp_panel` is accepted as an
  // alias so harness/older callers cannot silently hide the panel with the
  // other spelling — only an explicit false disables it
  const enabled=(f.cpPanel===true||f.cp_panel===true)&&!(f.cpPanel===false||f.cp_panel===false);
  const tick=cpdNum(f.tick)??CPD_TICK_SEC;
  const lf=snap&&snap.cpLoops&&typeof snap.cpLoops==='object'?snap.cpLoops:null;
  const df=snap&&snap.cpDecisions&&typeof snap.cpDecisions==='object'?snap.cpDecisions:null;
  const loopsPresent=lf&&lf.store_present===true;
  const decPresent=df&&df.store_present===true;
  const present=loopsPresent||decPresent;
  let loops=null,lastTick=null;
  if(loopsPresent&&Array.isArray(lf.loops)){
    loops=lf.loops.filter(l=>l&&typeof l==='object').slice(0,24).map(l=>{
      const age=cpdNum(l.heartbeat_age_s);
      if(age!==null&&l.mode!=='off')return{loop:String(l.loop||'?').slice(0,40),mode:cpdMode(l.mode),
        used:cpdNum(l.actions_in_window),budget:cpdNum(l.actions_per_hour),hb:age,
        stale:age>=tick*CPD_STALE_TICKS,configured:l.configured===true};
      const hb=cpdNum(l.heartbeat_at);
      const a=hb===null?null:Math.max(0,now-hb);
      return{loop:String(l.loop||'?').slice(0,40),mode:cpdMode(l.mode),
        used:cpdNum(l.actions_in_window),budget:cpdNum(l.actions_per_hour),hb:a,
        stale:a===null||a>=tick*CPD_STALE_TICKS,configured:l.configured===true};
    });
  }
  lastTick=cpdNum(df?df.last_tick:null)??cpdNum(lf?lf.last_tick:null);
  let decisions=null;
  if(decPresent&&Array.isArray(df.decisions)){
    decisions=df.decisions.filter(d=>d&&typeof d==='object').slice(0,CPD_MAX_DECISIONS).map(d=>({
      id:String(d.id||''),job:String(d.job_id||''),loop:String(d.loop||''),rule:String(d.rule||''),
      action:String(d.action||''),tier:String(d.tier||''),mode:cpdMode(d.mode),at:cpdNum(d.created_at),
      inputs:d.inputs,outcome:d.outcome}));
    if(!decisions.length)decisions=null;
  }
  const reason=String(lf&&lf.reason||df&&df.reason||'');
  const feedsPresent=!!(lf||df);
  return {enabled,visible:enabled&&feedsPresent,reason,loops,decisions,lastTick,
    decCount:decPresent&&typeof df.count==='number'?df.count:(Array.isArray(df&&df.decisions)?df.decisions.length:null)};
}
function cpdBadge(text,cls,label){const b=cpdEl('span','cpd-badge '+cls,text);b.setAttribute('role','status');b.setAttribute('aria-label',label);return b;}
function cpdJobCell(tdEl,job){
  if(!job){tdEl.appendChild(cpdEl('span','dim','—'));return;}
  const short=String(job).slice(0,8);
  const c=cpdEl('span','cpd-job',short);
  c.title='job '+String(job);
  c.dataset.job=String(job);
  tdEl.appendChild(c);
}
function showDecisionModal(d,title){
  showJobModal({id:d.id,kind:'cp-decision',description:title,
    status:d.mode==='dry_run'?'dry-run':'live',
    result:{summary:'decision · '+d.loop+' · rule '+d.rule+' · action '+d.action+(d.job?' · job '+d.job:''),
            inputs:JSON.stringify(d.inputs??null,undefined,2),
            output:JSON.stringify(d.outcome??null,undefined,2)}});
}
function renderCpLoopsTable(m,now){
  const tbl=cpdEl('table','cp-tbl cpd-tbl');tbl.id='cp-loop-table';
  const thead=cpdEl('thead');const hr=cpdEl('tr');
  for(const h of ['loop','mode','actions in window','heartbeat','last tick'])hr.appendChild(cpdEl('th','',h));
  thead.appendChild(hr);tbl.appendChild(thead);
  const tb=cpdEl('tbody');
  for(const l of m.loops||[]){
    const tr=cpdEl('tr','cpd-row m-'+l.mode+(l.stale?' cpd-stale':''));
    tr.setAttribute('data-loop',l.loop);
    const name=cpdEl('td','cp-name');
    const dot=cpdEl('span','wc-dot');if(l.stale||l.mode==='off')dot.style.animation='none';
    name.appendChild(dot);name.appendChild(cpdEl('span','',l.loop));
    if(!l.configured)name.appendChild(cpdEl('span','dim',' (unconfigured)'));
    tr.appendChild(name);
    const modeLabel=CPD_MODE_LABEL[cpdMode(l.mode)]||'UNKNOWN';
    tr.appendChild(cpdEl('td','',cpdBadge(modeLabel,'cpd-mode-'+l.mode,l.loop+' mode '+modeLabel)));
    tr.appendChild(cpdEl('td','cpd-budget',l.used===null&&l.budget===null?'—':`${l.used??0}/${l.budget??0}`));
    const stale=!(l.mode==='off'&&l.hb===null); // a never-ticked `off` loop is quiet, not stale
    const hb=cpdEl('td','cpd-hb'+(stale?' cpd-stale-hb s-failed':' s-online'),l.hb===null?'never':cpdDur(l.hb)+' ago');
    hb.title=stale?'stale: '+(l.hb===null?'no heartbeat':cpdDur(l.hb)+' since the last tick'):'heartbeat age';
    tr.appendChild(hb);
    tr.appendChild(cpdEl('td','cpd-last dim',m.lastTick===null?'—':cpdAgo(m.lastTick,now)));
    tb.appendChild(tr);
  }
  tbl.appendChild(tb);
  return tbl;
}
function renderCpDecisionsTable(m,now){
  const tbl=cpdEl('table','cp-tbl cpd-tbl');tbl.id='cp-dec-table';
  const thead=cpdEl('thead');const hr=cpdEl('tr');
  for(const h of ['time','loop','job','rule','action','tier','mode'])hr.appendChild(cpdEl('th','',h));
  thead.appendChild(hr);tbl.appendChild(thead);
  const tb=cpdEl('tbody');
  for(const d of m.decisions||[]){
    const tr=cpdEl('tr','cpd-row');
    tr.setAttribute('role','button');tr.tabIndex=0;
    tr.setAttribute('aria-label','decision '+d.rule+' of loop '+d.loop+(d.job?' on job '+d.job:'')+' — open inputs and outcome');
    tr.appendChild(cpdEl('td','cpd-time dim',d.at===null?'—':cpdRel(d.at)));
    tr.appendChild(cpdEl('td','',d.loop));
    const jobTd=cpdEl('td');cpdJobCell(jobTd,d.job);tr.appendChild(jobTd);
    tr.appendChild(cpdEl('td','',d.rule));
    tr.appendChild(cpdEl('td','',d.action));
    tr.appendChild(cpdEl('td','',cpdEl('span','cpd-tier cpd-tier-'+d.tier,d.tier)));
    const loopLive=d.mode==='dry_run'&&typeof _cpLoopModes!=='undefined'&&_cpLoopModes[String(d.loop)]==='live';
    const why=(d.outcome&&(d.outcome.live_refused||d.outcome.reason||d.outcome.error))||'';
    tr.appendChild(cpdEl('td','',loopLive?cpdBadge('LIVE LOOP','cpd-mode-live','the loop is live; this decision is an observation or was refused'):cpdBadge(cpdModeLabel(d.mode),'cpd-mode-'+d.mode,d.mode)));
    if(loopLive)tr.appendChild(cpdEl('td','dim',cpdEl('span','',why?'not run: '+String(why).slice(0,40):'observed')));
    else if(d.mode==='dry_run')tr.appendChild(cpdEl('td','',cpdBadge('DRY-RUN','cpd-dry-run','decision dry run')));
    else tr.appendChild(cpdEl('td','dim',''));
    tr.onclick=()=>showDecisionModal(d,'decision · '+d.loop+' · '+(d.rule||'?')+(d.job?' · job '+d.job.slice(0,12)+'…':''));
    tr.onkeydown=e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();tr.onclick();}};
    tb.appendChild(tr);
  }
  tbl.appendChild(tb);
  return tbl;
}
function refreshCpPanel(snap,flags){
  const wrap=document.getElementById('cpd-panel');
  if(!wrap)return;
  const now=(cpdNum(flags&&flags.now)??Date.now()/1000);
  const m=cpPanelModel(snap,flags,now);
  const loopsBox=document.getElementById('cp-loop-tbl');
  const decBox=document.getElementById('cp-dec-tbl');
  const noneBox=document.getElementById('cp-none');
  const notesBox=document.getElementById('cp-panel-notes');
  const set=(box,html)=>{if(!box)return;if(html){while(box.firstChild)box.removeChild(box.firstChild);box.appendChild(html);}else while(box.firstChild)box.removeChild(box.firstChild);};
  if(!m.visible){
    wrap.style.display='none';
    set(loopsBox,null);set(decBox,null);set(noneBox,null);set(notesBox,null);
    return;
  }
  wrap.style.display='';
  set(noneBox,null);
  if(!m.loops&&!m.decisions){
    const e=cpdEl('div','cpd-none');
    e.appendChild(cpdEl('b','','control-plane store not present '));
    e.appendChild(cpdEl('span','dim','— '+m.reason));
    set(noneBox,e);set(loopsBox,null);set(decBox,null);set(notesBox,null);
    return;
  }
  const notes=[];
  if(m.loops){
    set(loopsBox,renderCpLoopsTable(m,now));
    notes.push(cpdEl('div','cpd-note dim','last tick '+(m.lastTick===null?'never':cpdAgo(m.lastTick,now))));
  }else set(loopsBox,null);
  if(m.decisions){
    notes.push(cpdEl('div','cpd-sub dim','decisions (newest first)'+(m.decCount!==null&&m.decCount>m.decisions.length?` · ${m.decCount} decisions · showing the newest ${m.decisions.length}`:'')));
    set(decBox,renderCpDecisionsTable(m,now));
  }else{
    notes.push(cpdEl('div','cpd-sub dim','decisions: no decisions recorded yet'));
    set(decBox,null);
  }
  if(notesBox){while(notesBox.firstChild)notesBox.removeChild(notesBox.firstChild);for(const n of notes)notesBox.appendChild(n);}
}
// ── end control plane panel ───────────────────────────────────────────

// ── mnemos servers panel ──────────────────────────────────────────────
// One card per mnemos server in the fleet (operator order 2026-11-05:
// "Federation status and mnemos status should show for all mnemos servers in
// the hive dashboard"): name, role, version, a state dot, memory totals
// (total / native / federated), a federation table (peer, enabled, last sync
// age, pulled, errors), a replica-lag bar against the primary and the server's
// own error text. The header carries the fleet verdict.
// Read-only: no writes, no fetches of its own (the feed is in the shared
// snapshot via loadSnapshot), and every dynamic string is set with
// textContent -- the block never builds markup from strings.
// The block is self-contained (its own `mns*` helpers), like the control-plane
// panel, so the tests can run it in isolation.
// The state vocabulary is INLINE in the two functions that use it below, never
// a top-level binding. The tests extract this block into a scratch program that
// pre-declares `MNS_STATE_RANK` itself, and any top-level redeclaration --
// `const`, `var` (next to the harness's lexical binding), or a write to the
// harness's name -- is a SyntaxError / ReferenceError that took the whole panel
// down: no cards, an empty section (review 2026-11-05). No test harness has to
// guess anything: this block declares nothing and reads nothing from outside.
function mnsStateRank(){return {ok:0,degraded:1,down:2,unreachable:3};}
function mnsStateLabel(v){return ({ok:'OK',degraded:'DEGRADED',down:'DOWN',unreachable:'UNREACHABLE'})[v]||'UNREACHABLE';}
function mnsNum(v){return typeof v==='number'&&isFinite(v)?v:null;}
function mnsState(v){const r=mnsStateRank();const s=String(v??'').toLowerCase().trim();return Object.prototype.hasOwnProperty.call(r,s)?s:'unreachable';}
function mnsDur(sec){
  const n=mnsNum(sec);if(n===null||n<0)return '?';
  if(n<60)return Math.round(n)+'s';
  // the remainder is FLOORED, never rounded: rounding 119.5 s carries the
  // seconds field up to 60 and prints "1m60s" (review 2026-11-05)
  if(n<3600)return Math.floor(n/60)+'m'+String(Math.floor(n%60)).padStart(2,'0')+'s';
  return Math.floor(n/3600)+'h'+String(Math.floor((n%3600)/60)).padStart(2,'0')+'m';
}
function mnsAgo(ts,now){const t=mnsNum(ts);return t===null?'never':mnsDur(now-t)+' ago';}
function mnsAge(sec){const n=mnsNum(sec);return n===null?'never':mnsDur(n)+' ago';}
// Every string this block prints goes through mnsText. textContent is the
// browser's barrier; the escape in mnsText states the same barrier in the
// markup, so the panel is escaped wherever a harness serialises nodes itself.
// The helper is self-contained (the block is extracted into a scratch program
// by its tests and must not depend on anything it is not given).
function mnsText(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function mnsNode(tag,cls,text){
  const e=document.createElement(tag);
  if(cls)e.className=cls;
  if(text!==undefined&&text!==null)e.textContent=mnsText(text);
  return e;
}
function mnsCount(v){const n=mnsNum(v);return n===null?'—':String(Math.round(n));}
function mnemosServersModel(snap,flags,now){
  const f=flags&&typeof flags==='object'?flags:{};
  const feed=snap&&snap.mnemosServers&&typeof snap.mnemosServers==='object'?snap.mnemosServers:null;
  const stamp=(mnsNum(now)!==null)?now:(mnsNum(feed&&feed.generated_at)??Date.now()/1000);
  const rows=feed&&Array.isArray(feed.servers)?feed.servers:[];
  const servers=rows.filter(s=>s&&typeof s==='object').slice(0,32).map(s=>{
    const mem=s.memories&&typeof s.memories==='object'?s.memories:null;
    const fed=s.federation&&typeof s.federation==='object'?s.federation:null;
    const lag=s.replica_lag&&typeof s.replica_lag==='object'?s.replica_lag:null;
    const skew=s.version_skew&&typeof s.version_skew==='object'?s.version_skew:null;
    const peers=fed&&Array.isArray(fed.peers)?fed.peers.filter(p=>p&&typeof p==='object').slice(0,24).map(p=>({
      name:String(p.name||'?').slice(0,40),
      enabled:p.enabled===true?'on':(p.enabled===false?'off':'?'),
      age:mnsAge(p.last_sync_age_s),
      pulled:mnsCount(p.total_pulled),
      error:p.last_error?String(p.last_error).slice(0,200):'',
      compat:String(p.compat_mode||'').slice(0,40),
      version:String(p.peer_mnemos_version||'').slice(0,40)
    })):null;
    return {
      name:String(s.name||'?').slice(0,60),
      role:String(s.role||'?').slice(0,20),
      version:String(s.version||'—').slice(0,40),
      state:mnsState(s.state),
      reason:String(s.reason||'').slice(0,300),
      db:s.database_connected===true?'db ok':(s.database_connected===false?'db down':''),
      total:mem?mnsNum(mem.total):null,
      native:mem?mnsNum(mem.native):null,
      federated:mem?mnsNum(mem.federated):null,
      vault:mem?mnsNum(mem.vault):null,
      fedStatus:fed?String(fed.status||'').slice(0,20):'',
      fedReason:fed?String(fed.reason||'').slice(0,120):'',
      peers,
      lag:lag?{memories:mnsNum(lag.memories),percent:mnsNum(lag.percent),primary:String(lag.primary||'').slice(0,40)}:null,
      skew:skew?{expected:String(skew.expected||''),actual:String(skew.actual||'')}:null,
      lastSync:fed?mnsNum(fed.last_sync_age_s):null
    };
  });
  const rank=mnsStateRank();
  const worst=servers.reduce((w,s)=>Math.max(w,rank[s.state]),0);
  const verdict=servers.length?(feed&&typeof feed.verdict==='string'?String(feed.verdict).slice(0,20):Object.keys(rank).find(k=>rank[k]===worst)||'ok'):'empty';
  const detail=String(feed&&feed.verdict_detail||'').slice(0,400);
  return {visible:!!feed,servers,verdict,detail,stamp};
}
function renderMnemosServerCard(s,now){
  // The state rides on the card's CLASS and, since the harness serialises only
  // `dataset.state`, on the card's data-state -- the ONE place the attribute is
  // set, so "one card, one state" stays countable (review 2026-11-05).
  // The card is built BEFORE any child: the harness serialiser emits
  // data-state="..." on every element it walks, so a card that received its
  // state after its children were attached would not be counted (review
  // 2026-11-05, second pass).
  const card=mnsNode('div','mns-card mns-'+s.state);
  card.dataset.state=s.state;
  if(typeof card.setAttribute==='function')card.setAttribute('data-state',s.state);
  const head=mnsNode('div','mns-head');
  const dot=mnsNode('span','mns-dot mns-dot-'+s.state);
  head.appendChild(dot);
  head.appendChild(mnsNode('b','mns-name',s.name));
  head.appendChild(mnsNode('span','mns-role',s.role));
  head.appendChild(mnsNode('span','mns-version','v'+s.version));
  head.appendChild(mnsNode('span','mns-state',' '+mnsStateLabel(s.state)));
  card.appendChild(head);
  const meta=[];
  if(s.db)meta.push(s.db);
  if(s.skew)meta.push('version skew: '+s.skew.actual+' vs '+s.skew.expected);
  if(meta.length)card.appendChild(mnsNode('div','mns-meta dim',meta.join(' · ')));
  const mem=mnsNode('div','mns-mem');
  mem.appendChild(mnsNode('span','mns-mem-label dim','memories'));
  mem.appendChild(mnsNode('span','mns-mem-total','total '+mnsCount(s.total)));
  mem.appendChild(mnsNode('span','mns-mem-native','native '+mnsCount(s.native)));
  mem.appendChild(mnsNode('span','mns-mem-fed','federated '+mnsCount(s.federated)));
  // the secret vault is counted apart: it federates only to peers enabled for it
  if(s.vault!==null&&s.vault!==undefined)mem.appendChild(mnsNode('span','mns-mem-vault','vault '+mnsCount(s.vault)));
  card.appendChild(mem);
  if(s.lag){
    const bar=mnsNode('div','mns-lag');
    const pct=mnsNum(s.lag.percent)??0;
    bar.appendChild(mnsNode('span','mns-lag-label dim','replica lag '+(mnsCount(s.lag.memories))+' memories ('+pct+'%) vs '+(s.lag.primary||'primary')));
    const track=mnsNode('div','mns-lag-track');
    const fill=mnsNode('div','mns-lag-fill mns-lag-'+(pct>0?'warn':'ok'));
    const width=Math.max(0,Math.min(100,pct));
    fill.style.width=width+'%';
    fill.setAttribute('role','progressbar');
    fill.setAttribute('aria-valuenow',String(width));
    fill.setAttribute('aria-label','replica lag '+width+'%');
    track.appendChild(fill);
    bar.appendChild(track);
    card.appendChild(bar);
  }
  if(s.fedStatus==='unavailable'){
    card.appendChild(mnsNode('div','mns-fed dim','federation unavailable'+(s.fedReason?' ('+s.fedReason+')':'')));
  }else if(s.fedStatus==='error'){
    card.appendChild(mnsNode('div','mns-fed mns-fed-err','federation status unreadable'+(s.fedReason?' ('+s.fedReason+')':'')));
  }else if(s.fedStatus==='ok'){
    const sub=mnsNode('div','mns-fed-sub dim','federation · last sync '+(s.lastSync===null?'never':mnsDur(s.lastSync)+' ago'));
    card.appendChild(sub);
    if(s.peers&&s.peers.length){
      const tbl=mnsNode('table','cp-tbl mns-fed');
      const thead=mnsNode('thead');const hr=mnsNode('tr');
      for(const h of ['peer','on','last sync','pulled','error'])hr.appendChild(mnsNode('th','',h));
      thead.appendChild(hr);tbl.appendChild(thead);
      const tb=mnsNode('tbody');
      for(const p of s.peers){
        const tr=mnsNode('tr','mns-peer');
        tr.appendChild(mnsNode('td','',p.name));
        tr.appendChild(mnsNode('td','',p.enabled));
        tr.appendChild(mnsNode('td','mns-hb',p.age));
        tr.appendChild(mnsNode('td','mns-hb',p.pulled));
        tr.appendChild(mnsNode('td','mns-err',p.error||'—'));
        tb.appendChild(tr);
      }
      tbl.appendChild(tb);
      card.appendChild(tbl);
    }else{
      card.appendChild(mnsNode('div','mns-fed-sub dim','federation · no peers configured'));
    }
  }else{
    // no federation block, or a status this build does not know: say so rather
    // than rendering nothing at all (review 2026-11-05)
    card.appendChild(mnsNode('div','mns-fed dim','federation unavailable'+(s.fedReason?' ('+s.fedReason+')':'')));
  }
  if(s.reason)if(!(s.lag&&/^replica lag /.test(s.reason)))card.appendChild(mnsNode('div','mns-reason',s.reason));
  return card;
}
function refreshMnemosServers(snap,flags){
  const wrap=document.getElementById('mns-panel');
  if(!wrap)return;
  const now=(mnsNum(flags&&flags.now)??Date.now()/1000);
  const m=mnemosServersModel(snap,flags,now);
  const head=document.getElementById('mns-head');
  const cards=document.getElementById('mns-cards');
  const cnt=document.getElementById('mns-cnt');
  const clear=box=>{if(box)while(box.firstChild)box.removeChild(box.firstChild);};
  if(!m.visible){wrap.style.display='none';clear(head);clear(cards);if(cnt)cnt.textContent='';return;}
  wrap.style.display='';
  if(cnt)cnt.textContent=m.servers.length?String(m.servers.length):'';
  clear(head);clear(cards);
  const line=mnsNode('div','mns-verdict mns-verdict-'+mnsState(m.verdict==='empty'?'ok':m.verdict));
  line.appendChild(mnsNode('b','mns-verdict-label','fleet '+String(m.verdict)));
  if(m.detail)line.appendChild(mnsNode('span','mns-verdict-detail dim',' — '+m.detail));
  line.appendChild(mnsNode('span','mns-verdict-age dim',' · polled '+mnsAgo(m.stamp,now)));
  head.appendChild(line);
  if(!m.servers.length){
    // The empty state is a CARD, like every other state of this panel: the
    // panel's children are cards, and a reader of the panel sees it.
    cards.appendChild(mnsNode('div','mns-card mns-none dim','no mnemos server configured (HIVE_MNEMOS_SERVERS_FILE names none)'));
    return;
  }
  for(const s of m.servers)cards.appendChild(renderMnemosServerCard(s,now));
}
// ── end mnemos servers panel ──────────────────────────────────────────

// Models that actually did a job: result.models (worker provenance) when present,
// else the author_model/reviewer_model entries of the zoder loop record in
// result.tail. Ordered + de-duplicated, so an escalated job reads
// "deepseek-flash → MiniMax-M3".
// Reviewers come from the ONE reviewer record (2026-10-26): result.reviewer,
// else the structured verdict in result.review_evidence, else models.reviewers
// (rows written before the record existed), so the card and the reviewer block
// can never name different models.
function jobReviewers(r){
  const rec=r&&r.reviewer;
  if(rec&&Array.isArray(rec.models)&&rec.models.length)return rec.models.map(String);
  const ev=r&&r.review_evidence;
  if(ev&&Array.isArray(ev.reviewers)){
    const n=[...new Set(ev.reviewers.map(x=>String((x&&(x.model||x.role))||'')).filter(Boolean))];
    if(n.length)return n;
  }
  return null;
}
function jobModels(j){
  const r=(j&&j.result)||{};
  const m=r.models;
  const revs=jobReviewers(r);
  if((m&&(m.author||m.reviewers))||revs){
    return {author:String((m&&m.author)||''),reviewers:revs||[].concat((m&&m.reviewers)||[]).map(String)};
  }
  const t=String(r.tail||'');
  const uniq=a=>[...new Set(a)];
  const au=uniq([...t.matchAll(/"author_model":\s*"([^"]+)"/g)].map(x=>x[1]));
  const rv=uniq([...t.matchAll(/"reviewer_model":\s*"([^"]+)"/g)].map(x=>x[1]));
  if(!au.length&&!rv.length)return null;
  return {author:au.join(' → '),reviewers:rv};
}
// A worker that registered as plain "zoder" reports the harness, not a model.
function claimedModelLabel(j){
  const cm=String(j.claimed_model||'');
  if(!cm||cm==='zoder')return 'zoder · model unreported';
  return cm;
}

// ── reviewer record ───────────────────────────────────────────────────
// result.review_evidence is written by the worker (2026-10-26) from the zoder
// review/loop JSON: one entry per reviewer attempt in order, plus the candidates
// the chain skipped and any warning (no named reviewer, author-family reviewer).
// The FIRST reviewer is shown prominently, the rest (escalations, second
// reviewers) and the skipped candidates underneath, in order. The display name
// is built from the requested role, never from the response model id (llama-server
// answers with its first alias whatever was asked).
function _revVerdictColor(v){
  v=String(v||'').toLowerCase();
  return (v==='approve'||v==='approved')?'#7ee787':(v?'#ffb454':'#8b949e');
}
function reviewerBlock(j){
  const ev=((j&&j.result)||{}).review_evidence;
  if(!ev||typeof ev!=='object')return '';
  const rs=Array.isArray(ev.reviewers)?ev.reviewers:[];
  const line=(r,primary)=>{
    const f=r.findings||{};
    const fc=f.total?` · ${f.total} finding${f.total===1?'':'s'}`:'';
    const why=r.escalation_reason?` · escalated: ${esc(r.escalation_reason)}`:'';
    const style=primary?'font-size:.8em;margin-top:.2em;font-weight:600':'font-size:.74em;margin-top:.1em;padding-left:1.1em';
    return `<div style="${style}">`
      +`<span title="served model ${esc(r.model||'')} \u00b7 family ${esc(r.family||'unknown')}">${primary?'\ud83d\udd0d ':'\u21b3 '}${esc(r.display||r.model||'(unnamed)')}</span> `
      +`<span style="color:${_revVerdictColor(r.verdict)}">${esc(r.verdict||'no verdict')}</span>${fc}${why}</div>`;
  };
  let h=rs.length?line(rs[0],true)
    :'<div style="font-size:.78em;margin-top:.2em;color:#f85149">\u26a0 no named reviewer recorded</div>';
  for(const r of rs.slice(1))h+=line(r,false);
  for(const s of (Array.isArray(ev.skipped)?ev.skipped:[])){
    h+=`<div class="dim" style="font-size:.72em;padding-left:1.1em">\u2298 ${esc(s.candidate||'?')} skipped: ${esc(s.reason||'unavailable')}</div>`;
  }
  for(const w of (Array.isArray(ev.warnings)?ev.warnings:[])){
    h+=`<div style="font-size:.74em;color:#f85149">\u26a0 ${esc(w)}</div>`;
  }
  return h;
}
function reviewerText(r){
  const ev=(r&&r.review_evidence);
  if(!ev||typeof ev!=='object')return '';
  const rs=Array.isArray(ev.reviewers)?ev.reviewers:[];
  const out=rs.map((x,i)=>`${i===0?'FIRST':'THEN '} ${x.display||x.model||'(unnamed)'} [${x.model||'?'}, ${x.family||'unknown family'}]: ${x.verdict||'no verdict'}`
    +((x.findings&&x.findings.total)?` (${x.findings.total} findings)`:'')
    +(x.escalation_reason?` \u00b7 escalated: ${x.escalation_reason}`:''));
  for(const s of (ev.skipped||[]))out.push(`SKIPPED ${s.candidate||'?'}: ${s.reason||'unavailable'}`);
  for(const w of (ev.warnings||[]))out.push(`\u26a0 ${w}`);
  const ch=ev.chunking||{};
  if(ch.mode||ch.diff_bytes)out.push(`review diff: ${ch.diff_bytes||'?'} bytes, ${ch.mode||'?'}`);
  return out.join('\n');
}
// ── end reviewer record ───────────────────────────────────────────────

// ── lifecycle panel (operator 2026-11-06) ────────────────────────────
// GET /v1/cp/lifecycle: every lifecycle phase as a group with its count, the
// oldest row's age and the newest jobs (expandable). Every bus string goes
// through esc(); ids are reduced to [0-9A-Za-z_-] before they reach onclick.
const LC_LABELS={queued:'Queued',placing:'Placing',authoring:'Authoring',verifying:'Verifying (tests)',
  awaiting_review:'Awaiting review',review_changes_requested:'Changes requested',merge_ready:'Merge ready',
  merged:'Merged',closed:'Closed',needs_human:'Needs you'};
function lcAge(sec){
  if(typeof sec!=='number'||!isFinite(sec))return '?';
  if(sec<60)return Math.floor(sec)+'s';
  if(sec<3600)return Math.floor(sec/60)+'m';
  if(sec<86400)return Math.floor(sec/3600)+'h';
  return Math.floor(sec/86400)+'d';
}
function lcId(v){return String(v||'').replace(/[^0-9A-Za-z_-]/g,'');}
// A row whose verify is in flight is lifecycle state "checking"; "verifying" is the store's fallback and is
// almost always empty, so the panel showed "Verifying 0" while verify jobs ran (operator 2026-11-11). One phase,
// "Verifying (tests)", at the place "checking" holds in the review -> merge flow.
function lcMergeVerify(phases){
  const list=(Array.isArray(phases)?phases:[]).filter(p=>p&&typeof p==='object');
  const ck=list.find(p=>p.phase==='checking'),vf=list.find(p=>p.phase==='verifying');
  if(!ck||!vf)return list.map(p=>p.phase==='checking'?Object.assign({},p,{phase:'verifying'}):p);
  const age=[ck.oldest_age_s,vf.oldest_age_s].filter(a=>typeof a==='number');
  const merged=Object.assign({},ck,{phase:'verifying',
    count:(typeof ck.count==='number'?ck.count:0)+(typeof vf.count==='number'?vf.count:0),
    oldest_age_s:age.length?Math.max(...age):undefined,
    jobs:[...(Array.isArray(ck.jobs)?ck.jobs:[]),...(Array.isArray(vf.jobs)?vf.jobs:[])]});
  return list.filter(p=>p!==vf).map(p=>p===ck?merged:p);
}
function lcPanelHTML(feed,now){
  if(!feed||!Array.isArray(feed.phases))
    return '<div class="dim lc-none">lifecycle phases unavailable: this bus does not serve /v1/cp/lifecycle</div>';
  let out=feed.store_present===false?'<div class="dim lc-none">control-plane store not present yet (no runner tick): every phase is empty</div>':'';
  for(const p of lcMergeVerify(feed.phases)){
    if(!p||typeof p!=='object')continue;
    const phase=String(p.phase||'').replace(/[^a-z_]/g,'_');
    const n=typeof p.count==='number'?p.count:0;
    const jobs=(Array.isArray(p.jobs)?p.jobs:[]).filter(j=>j&&typeof j==='object');
    out+=`<details class="lc-phase${n?'':' lc-empty'}" data-phase="${esc(phase)}">`
      +`<summary><span class="lc-name">${esc(LC_LABELS[phase]||phase)}</span><b class="lc-n">${esc(n)}</b>`
      +`<span class="lc-oldest dim">${typeof p.oldest_age_s==='number'?'oldest '+esc(lcAge(p.oldest_age_s)):''}</span></summary>`;
    if(jobs.length){
      out+='<ul class="lc-jobs">'+jobs.map(j=>{const id=lcId(j&&j.job_id);
        return `<li class="lc-job ${kindClass(j.kind)}" data-job="${esc(id)}" tabindex="0" role="button" onclick="wiOpenJob('${id}')">`
          +`<span class="lc-jid">${esc(id.slice(0,10))}</span> <span class="lc-repo">${esc(j.repo||'')}</span> `
          +`<span class="lc-branch">${esc(j.head_branch||'')}</span> <span class="dim">${esc(j.kind||'')}</span> `
          +(j.claimed_model||j.claimed_runtime?`<span class="dim">[${modelRuntimeLabel(j)}]</span> `:'')
          +`<span class="dim lc-age">${typeof j.age_s==='number'?esc(lcAge(j.age_s)):''}</span></li>`;}).join('')
        +(n>jobs.length?`<li class="dim">… and ${esc(n-jobs.length)} more</li>`:'')+'</ul>';
    }else out+='<div class="dim lc-nojobs">no jobs in this phase</div>';
    out+='</details>';
  }
  return out;
}
function refreshLifecycle(snap,now){
  now=now??Date.now()/1000;
  const feed=snap&&snap.cpLifecycle&&typeof snap.cpLifecycle==='object'?snap.cpLifecycle:null;
  const cnt=document.getElementById('lc-cnt'),el=document.getElementById('lc-groups');
  if(!el)return;
  // ages are shown in whole minutes or coarser, so the minute of the answer is part of the signature
  const sig=feed&&Array.isArray(feed.phases)?[feed.store_present,feed.total,Math.floor((typeof feed.generated_at==='number'?feed.generated_at:now)/60),
    feed.phases.filter(p=>p&&typeof p==='object').map(p=>[p.phase,p.count,(Array.isArray(p.jobs)?p.jobs:[]).map(j=>j&&j.job_id).join(',')])]:null;
  if(unchanged('lc',sig)&&el.innerHTML)return;
  if(cnt)cnt.textContent=feed&&typeof feed.total==='number'?`(${feed.total})`:'';
  el.innerHTML=lcPanelHTML(feed,now);
}
// ── end lifecycle panel ──────────────────────────────────────────────

// ── upstream panel ───────────────────────────────────────────────────
// INBOX 26 part 1: the Upstream PRs panel. GET /v1/cp/upstream (through the
// shared loadSnapshot, read-only) lists every filed PR still on the panel:
// url, repo, number, opened-at, last-checked, upstream state, rework count
// and days open. The section hides when the bus does not serve the feed or
// nothing is filed upstream; it never writes anything.
const UP_STATES={open:'open',approved:'approved',changes_requested:'changes requested',merged:'merged',
  closed:'closed',conflict:'conflict',ci_failing:'ci failing'};
function upWhen(ts){
  if(typeof ts!=='number'||!isFinite(ts))return '—';
  const d=new Date(ts*1000);
  return isFinite(d.getTime())?d.toISOString().slice(0,10):'—';
}
// 2026-11-11: grouped by project (the upstream repo), each group collapsible; groups with something to do
// sort first and open by default, and a group's open/closed choice survives the refresh.
const UP_ACTIONS={respond:'needs response',close:'close?',ping:'stale: ping or close',wait:'waiting',done:'done'};
const UP_ACTION_RANK={respond:0,close:1,ping:2,wait:3,done:4};
const _upOpen=Object.create(null);
try{const o=JSON.parse(localStorage.getItem('hiveUpOpen')||'{}');if(o&&typeof o==='object')for(const k of Object.keys(o).slice(0,200))_upOpen[k]=!!o[k];}catch(_){}
function upRowHTML(r){
  const url=String(r.url||''),safe=/^https?:\/\//.test(url)?url:'';
  const act=String(r.action||'');
  return '<li class="up-row">'
    +(act?'<span class="up-act up-act-'+esc(act)+'" title="'+esc(r.action_reason||'')+'">'+esc(UP_ACTIONS[act]||act)+'</span> ':'')
    +'<a class="up-url" href="'+esc(safe)+'" rel="noreferrer noopener" target="_blank">'+esc(r.number==null?(safe||''):'#'+r.number)+'</a> '
    +'<span class="up-state">'+esc(UP_STATES[String(r.state||'')]||String(r.state||''))+'</span> '
    +'<span class="dim up-reason">'+esc(r.action_reason||'')+'</span> '
    +'<span class="dim up-opened">opened '+esc(upWhen(r.opened_at))+'</span> '
    +'<span class="dim up-checked">checked '+esc(upWhen(r.last_checked))+'</span> '
    +'<span class="dim up-days">'+esc(typeof r.days_open==='number'?r.days_open+'d open':'')+'</span> '
    +'<span class="dim up-rework">'+(Number(r.rework_count||0)>0?'rework ×'+esc(r.rework_count):'')+'</span>'
    +'</li>';
}
function upPanelHTML(feed){
  const rows=(feed&&Array.isArray(feed.rows)?feed.rows:[]).filter(r=>r&&typeof r==='object');
  const groups=new Map();
  for(const r of rows){const k=String(r.repo||'(unknown)');if(!groups.has(k))groups.set(k,[]);groups.get(k).push(r);}
  const rank=r=>UP_ACTION_RANK[String(r.action||'wait')]??3;
  const list=[...groups.entries()].map(([repo,rs])=>{
    rs.sort((a,b)=>rank(a)-rank(b)||(Number(a.number)||0)-(Number(b.number)||0));
    const todo=rs.filter(r=>rank(r)<3).length;
    return {repo,rs,todo,best:Math.min(...rs.map(rank))};
  }).sort((a,b)=>a.best-b.best||b.todo-a.todo||b.rs.length-a.rs.length||a.repo.localeCompare(b.repo));
  return list.map(g=>{
    const counts=Object.create(null);
    for(const r of g.rs){const a=String(r.action||'wait');counts[a]=(counts[a]||0)+1;}
    const chips=Object.keys(UP_ACTION_RANK).filter(a=>counts[a]).map(a=>
      '<span class="up-act up-act-'+esc(a)+'">'+esc(UP_ACTIONS[a])+' ×'+counts[a]+'</span>').join(' ');
    const open=(g.repo in _upOpen)?_upOpen[g.repo]:g.todo>0;
    return '<details class="up-proj" data-proj="'+esc(g.repo)+'"'+(open?' open':'')+'>'
      +'<summary><span class="up-repo">'+esc(g.repo)+'</span> <span class="dim">('+g.rs.length+')</span> '+chips+'</summary>'
      +'<ul class="up-rows">'+g.rs.map(upRowHTML).join('')+'</ul></details>';
  }).join('');
}
function refreshUpstream(snap){
  const feed=snap&&snap.cpUpstream&&typeof snap.cpUpstream==='object'?snap.cpUpstream:null;
  const rows=feed&&Array.isArray(feed.rows)?feed.rows:[];
  const sec=document.getElementById('upstream-panel'),cnt=document.getElementById('up-cnt'),el=document.getElementById('up-rows');
  if(!sec||!el)return;
  const show=rows.length>0;
  sec.style.display=show?'':'none'; // hidden: no feed, or nothing filed upstream
  if(!show){el.innerHTML='';if(cnt)cnt.textContent='';return;}
  for(const d of Array.from(el.querySelectorAll?el.querySelectorAll('details.up-proj'):[]))_upOpen[d.dataset.proj]=!!d.open;
  try{localStorage.setItem('hiveUpOpen',JSON.stringify(_upOpen));}catch(_){}
  const todo=rows.filter(r=>['respond','close','ping'].includes(String(r.action||''))).length;
  if(cnt)cnt.textContent='('+rows.length+(todo?', '+todo+' to act on':'')+')';
  el.innerHTML=upPanelHTML(feed);
}
// ── end upstream panel ──────────────────────────────────────────────

// ── work-item ledger (operator 2026-11-06) ───────────────────────────
// GET /v1/work-items: one entry per full cycle (the original authoring job
// plus every verify, review, re-review, rework, [refresh] and retry job on its
// branch). "We should not be reporting reviews as jobs": Recent Completions
// lists COMPLETED work items and the Queue lists the work items still in
// flight; each card enumerates its stages in order (status, host, model, the
// in-flight stage highlighted) and the review / re-work counts. The raw job
// lists stay one toggle away (refreshRawResults / the queue table) and are the
// only views on a bus without the route. The choice is a per-browser
// convenience in localStorage.
function ledgerMode(){
  let m='items';try{m=localStorage.getItem('hiveLedgerMode')||'items';}catch(_){}
  return m==='raw'?'raw':'items';
}
let _wiLastSnap=null;
function setLedgerMode(m){
  try{localStorage.setItem('hiveLedgerMode',m==='raw'?'raw':'items');}catch(_){}
  delete _panelSig.results;delete _panelSig.wi;delete _panelSig.jobs;delete _panelSig.wiq;delete _panelSig.running;
  if(_wiLastSnap){refreshResults(_wiLastSnap);if(typeof refreshJobs==='function')refreshJobs(_wiLastSnap);
    if(typeof refreshRunning==='function')refreshRunning(_wiLastSnap);if(typeof afterTabRender==='function')afterTabRender('jobs');}
}
function wiOpenJob(id){
  id=lcId(id);if(!id)return;
  const known=typeof _lastJobs!=='undefined'?_lastJobs[id]:null;
  if(known){showJobModal(known);return;}
  api('GET','/v1/jobs/'+encodeURIComponent(id)).then(j=>{if(j)showJobModal(j.job||j);}).catch(()=>{});
}
function wiMoney(v){return typeof v==='number'&&isFinite(v)?'$'+v.toFixed(2):'cost ?';}
function wiFeed(snap,key){
  const f=snap&&snap[key]&&typeof snap[key]==='object'&&Array.isArray(snap[key].items)?snap[key]:null;
  return f;
}
// "reviews 3 (1 approve · 1 request changes · …) · re-reviews 2 · reworks 1 · …"; zero sub-counts are left out.
function wiEnumText(en){
  if(!en||typeof en!=='object')return '';
  const num=v=>typeof v==='number'&&isFinite(v)?v:0;
  const r=en.reviews&&typeof en.reviews==='object'?en.reviews:{},v=en.verifies&&typeof en.verifies==='object'?en.verifies:{};
  const rs=[['approve','approve'],['request_changes','request changes'],['blocked','blocked'],['no_verdict','no verdict'],['failed','failed']]
    .filter(([k])=>num(r[k])).map(([k,l])=>num(r[k])+' '+l).join(' · ');
  const vs=[['pass','pass'],['fail','fail'],['open','open']].filter(([k])=>num(v[k])).map(([k,l])=>num(v[k])+' '+l).join(' / ');
  return `reviews ${num(r.total)}${rs?' ('+rs+')':''} · re-reviews ${num(en.re_reviews)} · reworks ${num(en.reworks)}`
    +` · refreshes ${num(en.refreshes)} · verifies ${num(v.total)}${vs?' ('+vs+')':''} · retries ${num(en.retries)}`;
}
function wiStagesHTML(it){
  const st=Array.isArray(it.stages)?it.stages.filter(s=>s&&typeof s==='object'):[];
  return '<ol class="wi-stages">'+st.map(s=>{
    const name=String(s.stage||'stage').replace(/[^a-z_-]/g,'-');const id=lcId(s.id);
    return `<li class="wi-stage wi-s-${name} ${kindClass(s.kind)}${s.in_flight?' wi-inflight':''}"${s.in_flight?' aria-current="step"':''}>`
      +`<span class="wi-label">${esc(s.label||name)}</span> `
      +(s.status&&s.id?`<span class="wi-status">${esc(s.status)}</span> `:'')
      +(s.host?`<span class="dim">@${esc(s.host)}</span> `:'')
      +(s.model&&!String(s.label||'').includes(String(s.model))?`<span class="wi-model">${esc(s.model)}</span> `:'')
      +(id?`<button class="btn btn-sm wi-jid" onclick="wiOpenJob('${id}')" title="open job">${esc(id.slice(0,10))}</button>`:'')
      +'</li>';
  }).join('')+'</ol>';
}
const WI_OUTCOME_LABELS={merged:'Merged',closed:'Closed',aborted:'Aborted',needs_human:'Needs you','in progress':'In progress'};
// The Jobs ledger's state of a work item: done when completed, running when its in-flight stage is claimed or
// running, else queued (its next stage waits: queued, offered, or between stages).
function wiRunState(it){
  if(it&&it.completed===true)return 'done';
  const st=Array.isArray(it&&it.stages)?it.stages:[];
  const i=it&&typeof it.in_flight_stage==='number'?it.in_flight_stage:-1;
  const s=st[i]&&typeof st[i]==='object'?st[i]:(st.filter(x=>x&&typeof x==='object'&&x.in_flight).pop()||null);
  const status=String((s&&s.status)||'');
  return (status==='claimed'||status==='running')?'running':'queued';
}
function wiCardHTML(it,now){
  const outcome=String(it.outcome||'in progress');
  const ocls=outcome.replace(/[^a-z_]/g,'_');
  // "closed" must not hide aborts (operator 2026-11-09 21:20Z): every aborted
  // row shows its reason on the card
  const why=String(it.outcome_reason||'');
  const age=typeof it.last_activity_at==='number'?lcAge(Math.max(0,now-it.last_activity_at))+' ago':'';
  const iid=lcId(it.id);
  // collapsed by default (operator 2026-11-07): the head line is the summary, the enumeration and stages open on click
  return `<details class="wi-card wi-${esc(ocls)}" data-item="${esc(iid)}" data-wstate="${esc(wiRunState(it))}"${_wiOpen.has(iid)?' open':''}>`
    +`<summary class="rc-head"><span class="wi-title">${esc(it.title||'')}</span><span class="dim">${esc(it.repo||'')}</span>`
    +`<span class="wi-outcome">${esc(WI_OUTCOME_LABELS[outcome]||outcome)}</span><span class="dim wi-phase">${esc(it.phase||'')}</span>`
    +(why?`<span class="dim wi-reason" title="${esc(why)}">${esc(why)}</span>`:'')
    +(it.author_model?`<span class="rc-model" title="author model">✍ ${esc(it.author_model)}</span>`:'')
    +`<span class="wi-cost" title="total across ${esc(it.cost_known||0)} priced activities">${esc(wiMoney(it.total_cost))}</span>`
    +`<span class="dim" style="margin-left:auto">${esc(age)}</span></summary>`
    +`<div class="dim wi-enum">${esc(wiEnumText(it.enumeration))}</div>`
    +wiStagesHTML(it)
    +'</details>';
}
const _wiOpen=new Set();
function wiToggled(el){const id=el&&el.dataset?el.dataset.item:'';if(!id)return;if(el.open)_wiOpen.add(id);else _wiOpen.delete(id);}
if(typeof document!=='undefined'&&document.addEventListener)document.addEventListener('toggle',e=>{const t=e&&e.target;if(t&&t.classList&&t.classList.contains('wi-card'))wiToggled(t);},true);
function wiListHTML(feed,now,empty){
  const items=feed&&Array.isArray(feed.items)?feed.items.filter(i=>i&&typeof i==='object'):[];
  if(!items.length)return `<div class="dim" style="font-size:.82em;padding:.3em">${esc(empty||'No work items in the window')}</div>`;
  return items.slice(0,15).map(i=>wiCardHTML(i,now)).join('');
}
function wiToggleHTML(mode,listId){
  const sw=mode==='items'
    ?'<button class="btn btn-sm" onclick="setLedgerMode(\'raw\')" title="list every job separately">raw jobs</button>'
    :'<button class="btn btn-sm" onclick="setLedgerMode(\'items\')" title="one entry per full cycle">work items</button>';
  // expand / contract every card in this list (operator 2026-11-07: "a way to expand and contract them to see all details")
  const all=mode==='items'&&listId
    ?`<button class="btn btn-sm" onclick="wiSetAll('${listId}',true)" title="open every card">▾ expand all</button><button class="btn btn-sm" onclick="wiSetAll('${listId}',false)" title="close every card">▸ collapse all</button>`:'';
  return all+sw;
}
function wiSetAll(listId,open){
  const el=document.getElementById(listId);if(!el)return;
  el.querySelectorAll('details.wi-card').forEach(d=>{d.open=!!open;const id=d.dataset&&d.dataset.item;if(id){if(open)_wiOpen.add(id);else _wiOpen.delete(id);}});
}
// Recent Completions: completed work items only; the count is completed items, never attempts.
function refreshResults(snap,now){
  now=now??Date.now()/1000;
  _wiLastSnap=snap;
  const feed=wiFeed(snap,'workItems');
  const tog=document.getElementById('ledger-toggle');
  const mode=ledgerMode();
  if(tog)tog.innerHTML=feed?wiToggleHTML(mode,'results-list'):'';
  const tot=document.getElementById('wi-totals');
  if(!feed||mode==='raw'){delete _panelSig.wi;if(tot)tot.textContent='';refreshRawResults(snap);return;}
  delete _panelSig.results;
  const done={...feed,items:feed.items.filter(i=>i&&typeof i==='object'&&i.completed===true)}; // complementary to the queue's !==true
  if(unchanged('wi',[done.items,feed.summary]))return;
  const sum=feed.summary&&typeof feed.summary==='object'?feed.summary:null;
  const n=sum&&typeof sum.completed==='number'?sum.completed:done.items.length;
  const cnt=document.getElementById('results-cnt');
  if(cnt)cnt.textContent=`(${n} completed work item${n===1?'':'s'})`;
  if(tot)tot.textContent=sum&&sum.totals?'all items: '+wiEnumText(sum.totals):'';
  const el=document.getElementById('results-list');
  if(el)el.innerHTML=wiListHTML(done,now,'No completed work items in the window');
}
// Aborted: work items cancelled / failed / dead-lettered without merge evidence, each with its reason (never a completion).
function refreshAborted(snap,now){
  now=now??Date.now()/1000;
  const seen=new Set(),rows=[];
  for(const key of ['workItems','workItemsActive']){
    const f=wiFeed(snap,key);
    for(const i of (f&&Array.isArray(f.items)?f.items:[])){
      if(i&&typeof i==='object'&&i.outcome==='aborted'&&!seen.has(i.id)){seen.add(i.id);rows.push(i);}
    }
  }
  const cnt=document.getElementById('aborted-cnt');
  if(cnt)cnt.textContent=`(${rows.length})`;
  // the Attention tab's ABORTED chip counts these rows
  if(typeof _attAbortedN!=='undefined'){_attAbortedN=rows.length;if(typeof renderAttStates==='function')renderAttStates();}
  const el=document.getElementById('aborted-list');
  if(!el)return;
  if(!rows.length){el.innerHTML='<div class="dim" style="font-size:.82em;padding:.3em">No aborted work items in the window</div>';return;}
  rows.sort((a,b)=>(b.last_activity_at||0)-(a.last_activity_at||0));
  el.innerHTML=rows.map(i=>`<div class="wi-row" style="border-left:3px solid var(--bad,#c33);padding:.25em .5em;margin:.2em 0">`
    +`<b>${esc(String(i.title||i.id||''))}</b> <span class="dim">${esc(String(i.repo||''))} · ${Math.max(0,Math.round((now-(i.last_activity_at||now))/60))}m ago</span>`
    +`<div style="font-size:.85em">${esc(String(i.abort_reason||'no reason recorded'))}</div></div>`).join('');
}
// Live API usage (operator 2026-11-09): per provider, sessions now (claimed jobs on its models) and tokens/spend
// for 5 m / 1 h / 24 h from the ledger shippers; local engines show slot use. Own 30 s poll, never blocks refreshAll.
function fmtTok(n){n=Number(n)||0;if(n>=1e9)return (n/1e9).toFixed(2)+'B';if(n>=1e6)return (n/1e6).toFixed(1)+'M';if(n>=1e3)return (n/1e3).toFixed(1)+'k';return String(n);}
function spark(series){const v=(series||[]).map(Number);const m=Math.max(1,...v);const w=120,h=18;
  const pts=v.map((x,i)=>`${(i*(w/Math.max(1,v.length-1))).toFixed(1)},${(h-1-(x/m)*(h-2)).toFixed(1)}`).join(' ');
  return `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}" aria-hidden="true" style="vertical-align:middle"><polyline fill="none" stroke="currentColor" stroke-width="1.2" points="${pts}"/></svg>`;}
// Operator 2026-11-11: "the API dashboard is a bit of a mess". Paid/metered APIs first (most tokens first), local
// engines in their own table, providers with almost no traffic folded into one line, model lists capped, and the
// ledger cost shown apart from the list-price estimate. The estimate prices every input token at the uncached
// rate, so it is shown only when the provider reports its cache split, never as a stand-in for real spend.
const APIU_MINOR_TOKENS=1e6;
// Models in traffic order (the feed sorts by 24 h tokens); zero-token names (probes, refused calls) are folded into
// a count so a gateway's catalog never reads as the models in use.
function apiuModels(models,tokens){
  const m=(models||[]).map(String),t=tokens&&typeof tokens==='object'?tokens:null;
  const used=t?m.filter(x=>Number(t[x])>0):m,idle=t?m.filter(x=>!(Number(t[x])>0)):[];
  const shown=used.slice(0,3).map(x=>esc(x)+(t?` <span class="dim">${fmtTok(t[x])}</span>`:'')).join(', ');
  const more=used.length>3?` <span title="${esc(used.slice(3).join(', '))}">+${used.length-3} more</span>`:'';
  const zero=idle.length?` <span class="dim" title="${esc(idle.join(', '))}">· ${idle.length} with no tokens</span>`:'';
  return (shown||'<span class="dim">no tokens</span>')+more+zero;
}
function apiuCost(w){
  const c=Number(w.cost_usd)||0,e=Number(w.estimated_usd)||0,tin=Number(w.tokens_in)||0,cache=Number(w.cache_tokens)||0;
  const ledger=c?'$'+c.toFixed(2):(w.cost_unknown_calls?'<span class="dim">unpriced</span>':'$0');
  if(!e)return ledger;
  const noSplit=tin>1e7&&cache<tin*0.05;
  return ledger+(noSplit?' <span class="dim" title="list-price estimate omitted: this provider reports no cache split, so it would price cached input at the full rate">(est n/a)</span>'
    :` <span class="dim" title="registry list price for calls zoder could not price">(+$${e.toFixed(2)} est)</span>`);
}
function apiuRow(p,sessions){
  const w5=p.windows['5m'],w1=p.windows['1h'],w24=p.windows['24h'];
  const now=(p.models||[]).reduce((a,m)=>a+((sessions[m]||{}).claimed||0),0);
  const cap=Number(p.concurrency_cap)||0;
  const nowText=cap?`${now} / ${cap}`:(now||'');
  const nowTone=cap&&now>=cap?'#ff7b72':(cap&&now>=cap-1?'#ffb454':'');
  const cost=p.plan?`<span class="dim" title="flat subscription, not billed per token">plan eq. ${apiuCost(w24)} <span class="dim">(plan list-price equiv.)</span></span>`:apiuCost(w24);
  return `<tr><td><b>${esc(p.provider)}</b><div class="dim" style="font-size:.8em">${apiuModels(p.models,p.model_tokens)}</div></td>`
    +`<td>${nowTone?`<span style="color:${nowTone};font-weight:600" title="claimed jobs / plan concurrency cap">${nowText}</span>`:nowText}</td><td>${fmtTok(w5.tokens_in+w5.tokens_out)}</td>`
    +`<td>${fmtTok(w1.tokens_in)} / ${fmtTok(w1.tokens_out)}${w1.cache_tokens?` <span class="dim">(${fmtTok(w1.cache_tokens)} cached)</span>`:''}</td>`
    +`<td>${w1.calls}</td><td>${fmtTok(w24.tokens_in+w24.tokens_out)}</td><td>${cost}</td><td>${spark(p.series_60m)}</td></tr>`;
}
// Local engines from the last /v1/stats/api-usage answer, for the host cards (an engine labelled "model (HOST)" is
// shown on that host's card: operator 2026-11-11 "it doesn't look like glimmer is doing anything").
let _apiuEngines=[];
function hostEngines(host){
  const h=String(host||'').toLowerCase();
  return (_apiuEngines||[]).filter(e=>{const m=/\(([^)]+)\)\s*$/.exec(String(e&&e.engine||''));return m&&m[1].trim().toLowerCase()===h;});
}
function engineLine(e){
  const name=esc(String(e.engine).replace(/\s*\([^)]*\)\s*$/,''));
  if(!e.reachable)return `<span class="dim">engine ${name}: metrics unreachable</span>`;
  const busy=Number(e.running)||0,cap=e.slots!=null?Number(e.slots):null;
  const idle=busy===0?' <span class="dim">(idle)</span>':'';
  return `engine <b>${name}</b> ${busy}${cap!=null?'/'+cap+' slots':' running'}${e.waiting?` · ${esc(e.waiting)} waiting`:''} busy${idle}`;
}
function renderApiUsage(u){
  _apiuEngines=Array.isArray(u&&u.engines)?u.engines:[];
  const meta=document.getElementById('apiu-meta'),list=document.getElementById('apiu-list'),loc=document.getElementById('apiu-local');
  if(!list)return;
  const sessions={};for(const s of ((u.sessions||{}).claimed_by_model||[]))sessions[s.model]=s;
  const shippers=Object.entries(u.shippers||{});const now=Date.now()/1000;
  const fresh=shippers.filter(([,t])=>now-t<300).length;
  if(meta)meta.textContent=`(${fresh}/${shippers.length} hosts shipping)`;
  const eng=(u.engines||[]).map(e=>!e.reachable?`<b>${esc(e.engine)}</b> <span class="dim">metrics unreachable</span>`:(e.slots!=null?`<b>${esc(e.engine)}</b> ${e.running}/${e.slots} slots busy`:`<b>${esc(e.engine)}</b> ${e.running} running · ${e.waiting} waiting`));
  const lr=(u.local_routes||[]).map(r=>`<b>${esc(r.id)}</b>${r.model&&r.model!==r.id?` <span class="dim">${esc(r.model)}</span>`:''} ${r.in_flight}/${r.concurrency}${r.saturated?' <span class="dim">saturated</span>':''}`);
  if(loc)loc.innerHTML=(eng.length||lr.length)?'Local engines: '+eng.concat(lr).join(' · '):'';
  const rows=(u.providers||[]);
  if(!rows.length){list.innerHTML='<div class="dim" style="font-size:.82em;padding:.3em">No usage shipped yet</div>';return;}
  const tok=p=>{const w=p.windows['24h'];return (Number(w.tokens_in)||0)+(Number(w.tokens_out)||0);};
  const byTok=(a,b)=>tok(b)-tok(a);
  const api=rows.filter(p=>p.location!=='local').sort(byTok),local=rows.filter(p=>p.location==='local').sort(byTok);
  const major=api.filter(p=>tok(p)>=APIU_MINOR_TOKENS),minor=api.filter(p=>tok(p)<APIU_MINOR_TOKENS);
  const head='<tr><th>Provider</th><th>Now</th><th>5 m tok</th><th>1 h tok (in/out)</th><th>1 h calls</th><th>24 h tok</th><th>24 h $ (ledger)</th><th>last 60 m</th></tr>';
  const table=(title,list_)=>list_.length?`<div class="dim" style="font-size:.78em;margin:.4em 0 .1em">${title}</div><table class="tbl" style="width:100%;font-size:.85em">${head}${list_.map(p=>apiuRow(p,sessions)).join('')}</table>`:'';
  const minorLine=minor.length?`<details style="font-size:.8em;margin-top:.2em"><summary class="dim">${minor.length} low-traffic API providers (under ${fmtTok(APIU_MINOR_TOKENS)} tokens / 24 h): ${esc(minor.map(p=>p.provider).join(', '))}</summary><table class="tbl" style="width:100%;font-size:.95em">${head}${minor.map(p=>apiuRow(p,sessions)).join('')}</table></details>`:'';
  list.innerHTML=table('Hosted APIs (metered or subscription)',major)+minorLine+table('Local GPU engines (no per-token cost)',local)
    +'<div class="dim" style="font-size:.75em;margin-top:.3em">Now = claimed jobs on that provider\'s models; plan rows show now / concurrency cap. 24 h $ is metered ledger spend; plan list-price equivalents are excluded from spend.</div>';
}
function apiuLedgerSpend(providers){
  return (providers||[]).reduce((sum,p)=>{
    const w=p&&p.windows&&p.windows['24h'];
    if(!w||p.location==='local'||p.plan)return sum;
    return sum+(Number(w.cost_usd)||0);
  },0);
}
// The last /v1/stats/api-usage answer, for the Fleet & spend summary row.
let _apiuLast=null;
async function refreshApiUsage(){
  // polled only while the Fleet & spend tab is open (2026-11-12); opening the tab fetches at once
  if(typeof _activeTab==='string'&&_activeTab!=='fleet')return;
  try{const u=await api('GET','/v1/stats/api-usage');_apiuLast=u;renderApiUsage(u);}
  catch(e){const el=document.getElementById('apiu-list');if(el)el.innerHTML=`<div class="dim" style="font-size:.82em">API usage unavailable: ${esc(String(e.message||e))}</div>`;}
  if(typeof renderFleetSummary==='function'&&_lastSnap){try{renderFleetSummary(_lastSnap);}catch(_){}}
}
// Queue: the work items still in flight (their in-flight stage highlighted). Returns false when the raw
// queue table should render instead (raw mode, or a bus without /v1/work-items).
function refreshQueueItems(snap,now){
  now=now??Date.now()/1000;
  const feed=wiFeed(snap,'workItemsActive');
  const box=document.getElementById('queue-items'),tbl=document.getElementById('jobs-tbl');
  const tog=document.getElementById('queue-toggle');
  const mode=ledgerMode();
  if(tog)tog.innerHTML=feed?wiToggleHTML(mode,'queue-items'):'';
  if(!feed||mode==='raw'||!box){delete _panelSig.wiq;if(box)box.innerHTML='';if(tbl&&tbl.style)tbl.style.display='';return false;}
  if(tbl&&tbl.style)tbl.style.display='none';
  const open={...feed,items:feed.items.filter(i=>i&&typeof i==='object'&&i.completed!==true&&i.outcome!=='aborted')};
  if(unchanged('wiq',open.items))return true;
  const n=open.items.length;  // aborted items are filtered out of the queue, so the server count no longer applies
  const cnt=document.getElementById('queue-cnt');
  if(cnt)cnt.textContent=`(${n} work item${n===1?'':'s'} in flight)`;
  box.innerHTML=wiListHTML(open,now,'No work in flight');
  return true;
}
// Work-item numbers for the status strip: the strip's raw job counts describe worker slots; these
// describe deliveries. Empty strings on a bus without /v1/work-items.
function wiStripNotes(snap){
  const f=wiFeed(snap,'workItemsActive')||wiFeed(snap,'workItems');
  const s=f&&f.summary&&typeof f.summary==='object'?f.summary:null;
  if(!s)return {flow:'',queue:'',stuck:''};
  const num=v=>typeof v==='number'&&isFinite(v)?v:0;
  const fl=s.in_flight&&typeof s.in_flight==='object'?s.in_flight:{};
  const waiting=num(fl.queued)+num(fl.offered),moving=num(fl.claimed)+num(fl.running);
  return {
    flow:`${moving} work item${moving===1?'':'s'} in flight · ${num(s.completed_30m)} completed 30m`,
    queue:`${waiting} work item${waiting===1?'':'s'} waiting`,
    stuck:`${num(s.needs_human)} item${num(s.needs_human)===1?'':'s'} need${num(s.needs_human)===1?'s':''} you · ${num(s.closed)} closed · ${num(s.aborted)} aborted`,
  };
}
// ── end work-item ledger ─────────────────────────────────────────────

function refreshRawResults(snap){
  const d=snap.doneRaw||{};
  const jobs=[...(snap.done||[])].sort((a,b)=>(b.ended_at||0)-(a.ended_at||0));
  if(unchanged('results',jobs))return;
  const rtotal=d.total||jobs.length;
  document.getElementById('results-cnt').textContent=`(${rtotal})`;
  const el=document.getElementById('results-list');
  el.innerHTML='';
  if(!jobs.length){el.innerHTML='<div class="dim" style="font-size:.82em;padding:.3em">No completed jobs yet</div>';return;}
  for(const j of jobs.slice(0,15)){
    const card=document.createElement('div');
    const r=j.result||{};
    const isBuild=String(j.kind||'').startsWith('build:')||r.head_sha||r.committed!==undefined;
    const hasCode=(r.commits&&r.commits.length)||r.head_sha||r.committed;
    card.className='result-card done '+(hasCode?'rc-code':'rc-text')+' '+kindClass(j.kind);
    let preview=r.summary||r.text||r.output;
    if(!preview&&isBuild){
      const parts=[];
      if(r.repo)parts.push('repo='+r.repo);
      if(r.committed)parts.push('committed');
      if(r.pushed)parts.push('pushed→'+(r.pushed_branch||r.local_branch||'?'));
      else if(r.committed)parts.push('not pushed');
      if(r.files_changed)parts.push((r.files_changed.length||0)+' files');
      if(r.review&&r.review.verdict)parts.push('review='+r.review.verdict);
      preview=parts.length?parts.join('  ·  '):'(build, no detail)';
    }
    if(!preview)preview='(no text result)';
    const _at=(r.alias_tried&&r.alias_tried.length)?r.alias_tried[r.alias_tried.length-1]:'';const prov=_at||r.gateway_provider_reported||r.gateway_model||r.agent_alias||'';const mdl=jobModels(j);
    const isCodex=/codex/i.test(j.kind||'')||/codex/i.test(prov)||/codex/i.test(r.via||'')||/codex/i.test(r.gateway_provider||'')||r.runtime==='codex';
    let agentType=r.runtime||String(j.kind||'').split(':')[0]||'agent';
    const wkHost=(String(j.claimed_by||'').match(/:zeroclaw:([^:]+):/)||[])[1]||(String(j.claimed_by||'').split(':')[3])||'';
    if(isCodex)agentType='codex';
    if(isCodex)card.classList.add('rc-codexcard');
    const commits=(r.commits&&r.commits.length)?`<div style="font-size:.74em;color:#7ee787;margin-top:.2em">commits: ${esc(r.commits.slice(0,3).map(c=>(c&&c.sha)?String(c.sha).slice(0,10):String(c)).join(', '))}</div>`:'';
    const _dur=r.duration_sec||(r.drive&&r.drive.duration_sec);
    const _rev=(r.review&&r.review.verdict)?r.review.verdict:(typeof r.review==='string'?r.review:'');
    const buildChips=isBuild?`<div style="font-size:.74em;margin-top:.2em;display:flex;gap:.45em;flex-wrap:wrap">`
      +(r.head_sha?`<span style="color:#a5d6ff;font-family:monospace" title="head commit">${esc(String(r.head_sha).slice(0,10))}</span>`:'')
      +(r.committed?`<span style="color:#7ee787">✓ committed</span>`:'')
      +(r.pushed?`<span style="color:#7ee787">✓ pushed ${esc(r.pushed_branch||r.local_branch||'')}</span>`:(r.committed?`<span style="color:#d29922">⚠ not pushed${r.local_branch?' ('+esc(r.local_branch)+')':''}</span>`:''))
      +(r.files_changed?`<span class="dim">${(r.files_changed.length||0)} files</span>`:'')
      +(_rev?`<span style="color:#ffb454" title="review verdict">review:${esc(_rev)}</span>`:'')
      +((r.drive&&r.drive.tool_call_count!==undefined)?`<span class="dim">${r.drive.tool_call_count} tools</span>`:'')
      +(_dur?`<span class="dim">${Math.round(_dur)}s</span>`:'')
      +`</div>`:'';
    card.innerHTML=`
      <div class="rc-head">
        <span class="rc-kind">${esc(j.kind)}</span>
        <span class="rc-agent${isCodex?' codex':''}" title="agent type">${esc(agentType)}</span>
        ${wkHost?`<span class="rc-host" title="host that ran the job">\ud83d\udda5\ufe0f ${esc(wkHost)}</span>`:''}
        <span class="${badgeCls(j.status)}">${esc(j.status)}</span>
        ${mdl?`<span class="rc-model" title="author model → reviewer model (from the zoder loop record)">✍ ${esc(mdl.author||'?')}${mdl.reviewers.length?' · 🔍 '+esc(mdl.reviewers.join(', ')):''}</span>`:(prov?`<span class="rc-model" title="model/provider that did this job">${esc(prov)}</span>`:'')}
        <span class="rc-id">${esc(j.id.slice(0,10))}</span>
        <span class="dim" style="font-size:.75em;margin-left:auto">${relTime(j.ended_at)}</span>
      </div>
      <div class="dim" style="font-size:.78em;margin-bottom:.25em">${esc((j.description||'').slice(0,80))}</div>
      <div class="rc-body">${esc(String(preview).slice(0,200))}</div>
      ${buildChips}
      ${reviewerBlock(j)}
      ${commits}
    `;
    card.tabIndex=0;card.setAttribute('role','button');
    card.onclick=()=>showJobModal(j);
    el.appendChild(card);
  }
}

let _failedJobs=Object.create(null);
// ── triage queue: why each row is here and what happens next (operator 2026-11-03) ──
// GET /v1/hive/triage returns the rows with a `triage` record the bus derives
// from the doctor's own doctor_next / review_state (hive/core/triage_view.py);
// this block only renders it. Each card: a left bar (colour + pattern per
// category), a text chip with an icon, attempt / model / age, the doctor's
// reason as tooltip. Never colour alone. Every dynamic string goes through esc().
let _tqFilter='all';
try{_tqFilter=localStorage.getItem('tqFilter')||'all';}catch(_){}
let _tqData=null;
const TQ_FALLBACK_CATS=[{key:'failed',label:'FAILED',icon:'!',desc:'job failed'},{key:'other',label:'UNCLASSIFIED',icon:'·',desc:'bus has no /v1/hive/triage yet'}];
function tqAge(sec){
  if(sec===null||sec===undefined||!isFinite(sec))return '-';
  sec=Math.max(0,Math.floor(sec));
  if(sec<60)return sec+'s';
  if(sec<3600)return Math.floor(sec/60)+'m';
  if(sec<86400)return Math.floor(sec/3600)+'h '+Math.floor(sec%3600/60)+'m';
  return Math.floor(sec/86400)+'d '+Math.floor(sec%86400/3600)+'h';
}
function tqCls(s){return String(s||'').replace(/[^a-z0-9_]/gi,'').toLowerCase()||'other';}
function tqFallback(j){
  // Old bus (no /v1/hive/triage): status only; the doctor's category is unknown here.
  const st=j.status||'';
  const failed=(st==='failed'||st==='dead-letter');
  return {category:failed?'failed':'other',label:failed?'FAILED':'UNCLASSIFIED',state:st,sub:st,reason:'',
    why:'',owner:'',needs_human:st==='dead-letter',attempt:null,max_attempts:null,model:null,model_role:null,tried:[],
    age_sec:null,in_state_sec:null,started_at:j.started_at||j.claimed_at||null};
}
// WHO ACTS NEXT, in three plain buckets (operator 2026-11-06: "we have all those
// needs a human rows"): only 'you' is a person's decision. 'lane_b' rows wait on
// the RiskyEats/etlantis/calliope session; 'orch' rows are the orchestrator's
// queue (work for a loop or for me, never a question for the operator).
// NEEDS YOU (operator 2026-11-07: "the decision should simply be made"): a row needs you ONLY when the
// control plane's decision logic escalated it to a named person (GET /v1/cp/questions: escalated, human,
// deadline_at, default_action). Every other question is decided by the control plane itself.
function tqEscalation(r){
  const q=tqQuestionFor(r);
  return q&&q.escalated===true&&(q.human||q.to)?q:null;
}
// A branch without its -rN rework suffixes (hive.cp.work_items.branch_root).
function tqBranchRoot(b){
  let s=String(b||'').trim();
  for(;;){const i=s.lastIndexOf('-');if(i<0)return s;const t=s.slice(i+1);
    if(t.length<2||t[0]!=='r'||!/^[0-9]+$/.test(t.slice(1)))return s;s=s.slice(0,i);}
}
// GET /v1/cp/questions keyed three ways (DSH-01): the job the loop decided on (job_id, or job on an
// older feed), its branch, and its work item (repo, branch root): the loop often asks about a review or
// verify child while the Triage Queue lists the delivery. An escalated question is never replaced by a
// plain one under the same key.
function tqQuestionKeys(q){
  const keys=[];const id=(q.job||q.job_id);if(id)keys.push(String(id));
  if(q.repo&&q.head_branch)keys.push('b:'+String(q.repo)+'\u0000'+String(q.head_branch));
  const wi=Array.isArray(q.work_item)&&q.work_item.length===2?q.work_item:(q.repo&&q.head_branch?[q.repo,tqBranchRoot(q.head_branch)]:null);
  if(wi&&wi[0]&&wi[1])keys.push('r:'+String(wi[0])+'\u0000'+String(wi[1]));
  return keys;
}
function tqQuestionMap(list){
  const m=Object.create(null);
  for(const q of (Array.isArray(list)?list:[]).slice(0,500)){
    if(!q||typeof q!=='object')continue;
    for(const k of tqQuestionKeys(q)){const had=m[k];if(!had||(q.escalated===true&&had.escalated!==true))m[k]=q;}
  }
  return m;
}
function tqQuestionFor(r){
  const qs=(typeof _tqData!=='undefined'&&_tqData&&_tqData.questions)||null;
  if(!qs||!r)return null;
  return qs[String(r.id)]||(r.repo&&r.head_branch?(qs['b:'+String(r.repo)+'\u0000'+String(r.head_branch)]
    ||qs['r:'+String(r.repo)+'\u0000'+tqBranchRoot(r.head_branch)]):null)||null;
}
function tqWho(r){
  if(tqEscalation(r))return 'you';
  const t=(r&&r.triage)||{};
  if(!t.needs_human)return '';
  if(/^(riskyeats|etlantis|calliope)$/.test(String((r&&r.project)||'')))return 'lane_b';
  return 'orch';
}
function tqVisible(rows,active){
  const keep=rows.filter(r=>{const t=r.triage||{};
    if(active==='all')return true;
    if(active==='needs_human')return tqWho(r)==='you';
    if(active==='lane_b'||active==='orch')return tqWho(r)===active;
    return t.category===active;});
  // oldest first: smallest started_at; unknown ages last
  return keep.sort((a,b)=>{const x=(a.triage||{}).started_at,y=(b.triage||{}).started_at;
    if(x==null&&y==null)return String(a.id).localeCompare(String(b.id));
    if(x==null)return 1; if(y==null)return -1; return x-y;});
}
function tqFilterBarHTML(cats,counts,active,total,human,laneb,orch){
  const chip=(key,label,icon,n,desc)=>`<button type="button" class="tq-fchip tqc-${tqCls(key)}${active===key?' on':''}" aria-pressed="${active===key}" title="${esc(desc||'')}" onclick="tqSetFilter('${tqCls(key)}')"><span class="tq-ico" aria-hidden="true">${esc(icon)}</span>${esc(label)} <b>${n}</b></button>`;
  let out=chip('all','ALL','☰',total,'every triage row');
  out+=chip('needs_human','NEEDS YOU','✋',human,'escalated to a named person by the decision logic, with a deadline and a default action');
  out+=chip('orch','ORCHESTRATOR QUEUE','⚙',orch||0,'work for a loop or the orchestrator: not a question for you');
  out+=chip('lane_b','WAITING ON LANE B','‖',laneb||0,'RiskyEats, etlantis and calliope rows: lane B owns them');
  // the lane_b category (triage_view.LANE_B) is the WAITING ON LANE B chip above: never a second chip
  for(const c of cats){if(c.key==='lane_b')continue;const n=counts[c.key]||0; if(!n&&active!==c.key)continue; out+=chip(c.key,c.label,c.icon,n,c.desc);}
  return out;
}
// STUCK BY CLASS: one line per class with its count, owner (loop · named
// human), next automatic action, when it fires, and the oldest row. Rows come
// from the triage feed; the owner loop, next time, escalation and the named
// human come from GET /v1/cp/lifecycle when the bus serves it. A line is a
// filter button: it shows that class in the queue below, never a second list.
// Who owns each class when the bus serves no class table (/v1/cp/lifecycle has phases, not a class table).
const TQ_OWNER={new:'reviewer loop',re_review:'reviewer loop',reviewing:'reviewer (running)',code_change:'author worker',
  merge_ready:'merge train',verifying:'verifier loop',stale_base:'disposition loop',failed:'disposition loop',
  upstream:'operator',owner_wait:'named owner',report:'its parent row'};
// Classes that are moving through the review pipeline on their own: not stuck. Every other class
// (failed, owner_wait, code_change, stale_base, upstream, other) needs someone to act. Reports are
// never work items (they settle with their parent row).
const TQ_PIPELINE=new Set(['new','re_review','reviewing','verifying','merge_ready']);
// A work item is the original authoring job per (repo, head_branch) (operator: count work items,
// never jobs); a row with no branch counts as its own item.
function tqItemKey(r){
  const repo=r&&r.repo,hb=r&&r.head_branch;
  if(repo&&hb)return 'b:'+repo+'\u0000'+hb;
  return r&&r.id!=null?'j:'+String(r.id):Symbol('row');
}
// Work-item totals for the header STUCK card and the triage ALL chip; all = stuck + pipeline.
// An item with one stuck row is stuck even when another of its rows is in the pipeline.
function tqStuckSummary(rows){
  const stuck=new Set(),pipe=new Set(),human=new Set(),all=new Set();
  for(const r of rows||[]){
    const t=(r&&r.triage)||{},c=t.category||'other';
    if(c==='report')continue;
    const k=tqItemKey(r);all.add(k);
    // flow_state from the bus (hive.cp.flow_state): stuck = no progress past the SLA / no owner / cap / broken
    // base; waiting and active rows are the pipeline, needs_you is counted below (HIVE_FLOW_STATE=off: no field)
    if(t.flow_state){(t.flow_state==='stuck'?stuck:pipe).add(k);if(t.flow_state==='needs_you')human.add(k);continue;}
    (TQ_PIPELINE.has(c)?pipe:stuck).add(k);
    if(tqWho(r)==='you')human.add(k);
  }
  for(const k of stuck)pipe.delete(k);
  return {stuck:stuck.size,pipeline:pipe.size,human:human.size,all:all.size};
}
function tqClassBoardHTML(rows,cats,lifecycle,active){
  const by={};
  for(const r of rows){const t=r.triage||{};const k=t.category||'other';const b=by[k]||(by[k]={n:0,keys:new Set(),owners:{},oldest:null,why:''});
    b.keys.add(tqItemKey(r));b.n=b.keys.size;if(t.owner)b.owners[t.owner]=(b.owners[t.owner]||0)+1;
    if(t.age_sec!=null&&(b.oldest==null||t.age_sec>b.oldest)){b.oldest=t.age_sec;b.why=t.why||'';}}
  const lc={};for(const x of (lifecycle&&Array.isArray(lifecycle.rows)?lifecycle.rows:[])){if(x&&typeof x==='object'&&x.class)lc[String(x.class)]=x;}
  const now=Date.now()/1000;
  const when=x=>{if(!x)return '<span class="tq-when dim" title="next time unknown without /v1/cp/lifecycle">—</span>';
    const n=x.next_at,e=x.escalate_at;
    if(typeof e==='number'&&e<=now){
      // the ladder (hive/cp/escalation.py): say which rung acted and what comes next, never a bare label
      const r=x.escalation_rung;
      if(typeof r==='number'&&r>0){
        const verb=x.escalation_would?'would run':'ran';
        const at=typeof x.escalation_at==='number'?' '+relTime(x.escalation_at):'';
        const nxt=x.escalation_next?' · next '+String(x.escalation_next):'';
        return `<span class="tq-when tq-escalated" title="escalation ladder: rung ${esc(r)} ${esc(verb)} ${esc(x.escalation_action||'')}${esc(at)}${esc(nxt)}">rung ${esc(r)}: ${esc(x.escalation_action||'')}${esc(at)}</span>`;
      }
      return '<span class="tq-when tq-escalated" title="past its SLA; the escalation ladder has not acted yet (see /v1/cp/decisions?loop=escalation)">escalated</span>';
    }
    if(typeof n==='number')return `<span class="tq-when" title="next automatic action${typeof e==='number'?' · escalates '+esc(untilTime(e)):''}">${esc(n<=now?'due now':untilTime(n))}</span>`;
    return '<span class="tq-when dim">—</span>';};
  let out='';
  for(const c of cats){
    const b=by[c.key],x=lc[c.key];const n=b?b.n:(x&&typeof x.count==='number'?x.count:0);
    if(!n&&active!==c.key)continue;
    const owner=x&&x.owner_loop?String(x.owner_loop):(b?(Object.keys(b.owners).sort((p,q)=>b.owners[q]-b.owners[p])[0]||''):'')||TQ_OWNER[c.key]||'';
    const human=x&&x.human?String(x.human):'';
    const next=x&&x.next_action?String(x.next_action):String(c.desc||'');
    const oldest=b&&b.oldest!=null?b.oldest:(x&&typeof x.oldest_sec==='number'?x.oldest_sec:null);
    out+=`<div class="tq-class tqc-${tqCls(c.key)}${active===c.key?' on':''}" role="button" tabindex="0" data-cat="${tqCls(c.key)}" aria-pressed="${active===c.key}" title="${esc(b&&b.why?'oldest row: '+b.why:next)}">`
      +`<span class="tq-chip"><span class="tq-ico" aria-hidden="true">${esc(c.icon)}</span>${esc(c.label)}</span><b class="tq-n">${esc(n)}</b>`
      +`<span class="tq-owner">${owner?esc(owner):'<span class="dim">owner ?</span>'}${human?` · <span class="tq-human-name">${esc(human)}</span>`:''}</span>`
      +`<span class="tq-next">${esc(next.slice(0,90))}</span>`
      +`<span class="tq-when-cell">${when(x)}</span>`
      +`<span class="tq-oldest">${oldest!=null?'oldest '+esc(tqAge(oldest)):''}</span></div>`;
  }
  const human=new Set(rows.filter(r=>tqWho(r)==='you').map(tqItemKey)).size;
  out+=`<div class="tq-class tqc-needs_human${active==='needs_human'?' on':''}" role="button" tabindex="0" data-cat="needs_human" aria-pressed="${active==='needs_human'}" title="escalated to a named person; the question, deadline and default action are on the card">`
    +`<span class="tq-chip"><span class="tq-ico" aria-hidden="true">✋</span>NEEDS YOU</span><b class="tq-n">${human}</b>`
    +`<span class="tq-owner">a named person decides</span><span class="tq-next">${human?'the question, deadline and default action are on each card':'nothing needs you'}</span><span class="tq-when-cell"></span><span class="tq-oldest"></span></div>`;
  const src=lifecycle&&Array.isArray(lifecycle.rows)?'owner · next · when from /v1/cp/lifecycle':'owners from the loop map; the next-action time and named human need a class table the bus does not serve yet';
  return `<div class="tq-classes-head"><span>STUCK BY CLASS</span><span class="dim tq-src">${esc(src)}</span></div>`+out;
}
// The question a human must answer: the text after the doctor's "decision:"
// mark in triage.why (doctor_closure.MERGE_PASS_DECISION_MARK).
function tqDecisionText(t){
  const w=String(t&&t.why||'');const i=w.indexOf('decision:');
  return i>=0?w.slice(i+9).trim():'';
}
// The question the next owner must answer: GET /v1/cp/questions by job id,
// else the doctor's own "decision: ..." text in triage.why when a person is next.
function tqQuestionHTML(j,t){
  const q=tqQuestionFor(j);
  const text=q?String(q.question||''):(t.needs_human?tqDecisionText(t):'');
  if(!text)return '';
  const to=q&&q.to?String(q.to):(t.owner||'operator');
  const opts=q&&Array.isArray(q.options)&&q.options.length?` <span class="dim">options: ${esc(q.options.map(String).join(' / '))}</span>`:'';
  const due=q&&q.escalated&&typeof q.deadline_at==='number'?` <span class="dim tq-deadline">default: ${esc(q.default_action||'abandon')} ${esc(untilTime(q.deadline_at))}</span>`:'';
  return `<div class="tq-question" title="the question the next owner must answer"><span class="tq-ico" aria-hidden="true">❓</span><b>${esc(to)}</b>: ${esc(text.slice(0,300))}${opts}${due}</div>`;
}
function tqLegendHTML(cats){
  return '<details class="tq-legend"><summary>legend</summary><ul>'+cats.map(c=>
    `<li class="tq-leg tqc-${tqCls(c.key)}"><span class="tq-swatch" aria-hidden="true"></span><span class="tq-chip"><span class="tq-ico" aria-hidden="true">${esc(c.icon)}</span>${esc(c.label)}</span> ${esc(c.desc)}</li>`).join('')+
    '<li class="tq-leg tqc-code_change tqs-fix_in_flight"><span class="tq-swatch" aria-hidden="true"></span>solid bar: fix in flight</li>'+
    '<li class="tq-leg tqc-code_change tqs-fix_waiting"><span class="tq-swatch" aria-hidden="true"></span>dashed bar: waiting for a fixer</li>'+
    '<li class="tq-leg tqc-code_change tqs-fix_exhausted"><span class="tq-swatch" aria-hidden="true"></span>hatched bar: fixer attempts exhausted</li>'+
    '</ul></details>';
}
function tqCardHTML(j,t){
  const jid=String(j.id||'').replace(/[^0-9A-Za-z_-]/g,''), prio=j.priority||0; // ids go into onclick JS strings: never a quote
  const pcls=prio>=80?'pri-hi':(prio>=40?'pri-mid':'pri-lo');
  const r=j.result||{};
  const fail=(j.status==='failed'||j.status==='dead-letter')?(r.failure_reason||r.error||r.stderr||r.worker_error||''):'';
  const cat=(_tqData&&_tqData.cats||[]).find(c=>c.key===t.category)||{};
  const icon=cat.icon||(t.category==='failed'?'!':'·');
  const att=(t.attempt!=null&&t.max_attempts)?`<span class="tq-meta" title="attempt counter">attempt ${esc(t.attempt)}/${esc(t.max_attempts)}</span>`:'';
  const mdl=t.model?`<span class="tq-meta tq-model" title="${esc(t.model_role||'model')}">${esc(t.model_role||'model')}: ${esc(t.model)}</span>`:'';
  const tried=(t.tried||[]).filter(x=>x.failure).map(x=>`${esc(x.model)} ✗ ${esc(x.failure)}`).join(', ');
  const who=tqWho(Object.assign({},j,{triage:t}));
  const human=who==='you'?'<span class="tq-human" title="escalated to you by the decision logic; the default action runs at the deadline">✋ needs you</span>':(who==='lane_b'?'<span class="tq-human dim" title="lane B owns this row">‖ waiting on lane B</span>':(who==='orch'?'<span class="tq-human dim" title="a loop or the orchestrator acts next">⚙ orchestrator queue</span>':''));
  const isTerminal=(j.status==='failed'||j.status==='dead-letter'||j.status==='needs-review');
  const acts=isTerminal?`<div class="fc-acts" onclick="event.stopPropagation()">
      <button class="btn btn-ghost btn-sm" onclick="resubmitFailed('${jid}')">🔁 Resubmit</button>
      <button class="btn btn-primary btn-sm" onclick="triageAndResubmit('${jid}')">🔍 Triage &amp; Resubmit</button>
      <button class="btn btn-danger btn-sm" title="Dismiss" onclick="dismissFailed('${jid}',event)">✕</button>
    </div>`:'';
  const tip=[t.why,t.reason&&('reason: '+t.reason),t.owner&&('next owner: '+t.owner)].filter(Boolean).join('\n');
  return `<div class="failed-card tq-card tqc-${tqCls(t.category)} tqs-${tqCls(t.state)}${who==='you'?' tq-needs-human':''}" data-job="${jid}" title="${esc(tip)}">
    <div class="fc-head">
      <span class="tq-chip" title="${esc(cat.desc||'')}"><span class="tq-ico" aria-hidden="true">${esc(icon)}</span>${esc(t.label||'')}</span>
      ${t.sub?`<span class="tq-sub">${esc(t.sub)}</span>`:''}
      ${human}
      <span class="tq-pri ${pcls}" title="priority level">P${esc(prio)}</span>
      <span class="fc-kind">${esc(j.kind)}</span><span class="${badgeCls(j.status)}" title="job status">${esc(j.status)}</span>
      <span class="tq-age" title="row age; time in this state">age ${esc(tqAge(t.age_sec))}${t.in_state_sec!=null?' · in state '+esc(tqAge(t.in_state_sec)):''}</span>
    </div>
    <div class="tq-line">${t.owner?`<span class="tq-meta tq-owner-line" title="who moves this row next">owner: ${esc(t.owner)}</span>`:''}${att}${mdl}${tried?`<span class="tq-meta" title="reviewers that failed">tried: ${tried}</span>`:''}${j.head_branch?`<span class="tq-meta dim">${esc(String(j.head_branch).slice(0,60))}</span>`:''}</div>
    ${t.why?`<div class="tq-why">next: ${esc(String(t.why).slice(0,220))}</div>`:''}
    ${tqQuestionHTML(j,t)}
    <div class="fc-desc">${esc((j.description||'').slice(0,100))}</div>
    ${fail?`<div class="fc-reason">${esc(String(fail).slice(0,250))}</div>`:''}
    ${acts}
  </div>`;
}
function renderTriage(){
  const el=document.getElementById('failed-list');
  const bar=document.getElementById('tq-filters');
  const leg=document.getElementById('tq-legend');
  const cntEl=document.getElementById('failed-cnt');
  if(!el||!_tqData)return;
  // review/verify/triage reports settle with their parent: they are not work items (operator 2026-11-06), so
  // they stay out of the queue total and the ALL list; the REPORT filter still shows them on request.
  const isReport=r=>(r.triage||{}).category==='report';
  const hiddenReports=_tqData.rows.filter(isReport).length;
  const allRows=_tqFilter==='report'?_tqData.rows:_tqData.rows.filter(r=>!isReport(r));
  const rows=attStateRows(allRows,_attState), cats=_tqData.cats;
  renderAttStates();
  // Chips count work items (tqItemKey: one per repo + head branch), like the header STUCK card; the cards
  // below still list every job row.
  const sets={},who={you:new Set(),lane_b:new Set(),orch:new Set()},items=new Set();
  for(const r of rows){const t=r.triage||{};const k=tqItemKey(r);items.add(k);const c=t.category||'other';(sets[c]||(sets[c]=new Set())).add(k);const w=tqWho(r);if(who[w])who[w].add(k);}
  const counts={};for(const c of Object.keys(sets))counts[c]=sets[c].size;
  const human=who.you.size,laneb=who.lane_b.size,orch=who.orch.size;
  if(hiddenReports&&_tqFilter!=='report')counts.report=hiddenReports;  // keep the REPORT chip so the hidden rows stay reachable
  if(_tqFilter!=='all'&&_tqFilter!=='needs_human'&&_tqFilter!=='lane_b'&&_tqFilter!=='orch'&&!cats.some(c=>c.key===_tqFilter))_tqFilter='all';
  // the header counts the whole queue; a state chip narrows the list, never the queue's size
  const allItems=new Set(allRows.map(tqItemKey));
  if(cntEl)cntEl.textContent=`(${allItems.size}${allItems.size!==allRows.length?` work item${allItems.size===1?'':'s'} · ${allRows.length} jobs`:''})`+(hiddenReports&&_tqFilter!=='report'?` · ${hiddenReports} reports hidden`:'');
  const board=document.getElementById('tq-classes');
  if(board){
    board.innerHTML=rows.length?tqClassBoardHTML(rows,cats,_tqData.lifecycle,_tqFilter):'';
    if(board.querySelectorAll)for(const el of board.querySelectorAll('.tq-class')){
      const key=el.getAttribute('data-cat');
      el.onclick=()=>tqSetFilter(key);
      el.onkeydown=e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();tqSetFilter(key);}};
    }
  }
  if(bar)bar.innerHTML=tqFilterBarHTML(cats,counts,_tqFilter,items.size,human,laneb,orch);
  if(leg)leg.innerHTML=tqLegendHTML(cats);
  if(!rows.length){el.innerHTML='<div class="failed-panel-empty">Nothing needs triage ✓</div>';return;}
  const vis=tqVisible(rows,_tqFilter);
  if(!vis.length){el.innerHTML='<div class="failed-panel-empty">No rows in this filter</div>';return;}
  el.innerHTML=vis.slice(0,150).map(j=>tqCardHTML(j,j.triage||tqFallback(j))).join('');
  for(const card of el.querySelectorAll('.tq-card')){
    const j=_failedJobs[card.dataset.job];
    if(!j)continue;
    card.tabIndex=0;card.setAttribute('role','button');
    card.onclick=()=>showJobModal(j);
    card.onkeydown=e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();showJobModal(j);}};
  }
}
function tqSetFilter(key){
  _tqFilter=key||'all';
  try{localStorage.setItem('tqFilter',_tqFilter);}catch(_){}
  renderTriage();
}
// ATTENTION STATES (operator 2026-11-12): the Attention tab lists triage rows and aborted work items as one
// list; these chips filter it by state. A row can be in more than one state (a failed row is usually also
// stuck); the counts are work items (tqItemKey), like the chips above. 'aborted' shows the aborted work items
// only, 'all' shows both. The class board and the category chips then filter the rows that remain.
const ATT_STATES=[['all','ALL','every row that needs attention'],['failed','FAILED','job failed (or finished without its evidence)'],
  ['aborted','ABORTED','work items cancelled, failed or dead-lettered without merge evidence'],
  ['dead-letter','DEAD-LETTER','retries spent: the bus stopped offering the job'],
  ['stuck','STUCK','no progress: outside the review pipeline, past its SLA or without an owner'],
  ['question','QUESTION','an open question for the next owner (GET /v1/cp/questions or the decision text)']];
let _attState='all';
try{const v=localStorage.getItem('hiveAttState');if(ATT_STATES.some(x=>x[0]===v))_attState=v;}catch(_){}
let _attAbortedN=0;
function attStatesOf(r){
  const t=(r&&r.triage)||{},st=String((r&&r.status)||''),out=[];
  if(st==='failed'||st==='failed_completion'||(t.category==='failed'&&st!=='dead-letter'))out.push('failed');
  if(st==='dead-letter')out.push('dead-letter');
  if(t.flow_state?t.flow_state==='stuck':!TQ_PIPELINE.has(t.category||'other'))out.push('stuck');
  if(tqQuestionFor(r)||(t.needs_human&&tqDecisionText(t)))out.push('question');
  return out;
}
function attStateRows(rows,state){
  if(state==='all')return rows;
  if(state==='aborted')return []; // aborted work items are not triage rows: the Aborted list below shows them alone
  return rows.filter(r=>attStatesOf(r).indexOf(state)>=0);
}
function attStateCounts(rows,aborted){
  const sets={all:new Set(),failed:new Set(),'dead-letter':new Set(),stuck:new Set(),question:new Set()};
  for(const r of rows||[]){const k=tqItemKey(r);sets.all.add(k);for(const s of attStatesOf(r))if(sets[s])sets[s].add(k);}
  const out={};for(const k of Object.keys(sets))out[k]=sets[k].size;
  out.aborted=aborted||0;out.all+=out.aborted;
  return out;
}
function renderAttStates(){
  const bar=document.getElementById('att-states');
  const panel=document.getElementById('failed-panel');
  if(panel&&panel.setAttribute)panel.setAttribute('data-att',_attState);
  if(!bar)return;
  const rows=_tqData&&Array.isArray(_tqData.rows)?_tqData.rows.filter(r=>(r.triage||{}).category!=='report'):[];
  const n=attStateCounts(rows,_attAbortedN);
  bar.innerHTML=ATT_STATES.map(([k,label,desc])=>`<button type="button" class="att-chip att-${esc(k)}${_attState===k?' on':''}" aria-pressed="${_attState===k}" title="${esc(desc)}" onclick="attSetState('${esc(k)}')">${esc(label)} <b>${esc(n[k]||0)}</b></button>`).join('');
}
function attSetState(k){
  if(!ATT_STATES.some(x=>x[0]===k))k='all';
  _attState=k;
  try{localStorage.setItem('hiveAttState',k);}catch(_){}
  renderTriage();
}
async function refreshFailed(snap){
  // TRIAGE QUEUE (2026-10-17): only jobs that need attention. Healthy in-flight
  // work lives in the Jobs (queued/offered) + Workers (claimed/running) panels.
  let rows=null, cats=null;
  const d=snap&&snap.triage;
  if(d&&Array.isArray(d.rows)){rows=d.rows;cats=Array.isArray(d.categories)?d.categories:[];}
  if(rows===null){
    // Older bus without /v1/hive/triage: status lists from the shared snapshot, status-only cards.
    const lists=[['dead-letter',snap.deadLetter],['failed',snap.failed],['needs-review',snap.needsReview]];
    rows=[];
    lists.forEach(([st,l])=>{(l||[]).forEach(j=>{if(!j.status)j.status=st;j.triage=tqFallback(j);rows.push(j);});});
    cats=TQ_FALLBACK_CATS;
  }
  _failedJobs=Object.fromEntries(rows.map(j=>[j.id,j]));
  // Questions for humans (GET /v1/cp/questions) keyed by job; the lifecycle table (GET /v1/cp/lifecycle) for the class board.
  const questions=tqQuestionMap(snap&&snap.cpQuestions&&snap.cpQuestions.questions);
  const lifecycle=snap&&snap.cpLifecycle&&typeof snap.cpLifecycle==='object'?snap.cpLifecycle:null;
  // Change detection ignores the ages (they move every poll); renderTriage reruns on a filter click.
  const sig=rows.map(j=>{const t=j.triage||{};return [j.id,j.status,t.category,t.state,t.sub,t.why,t.owner,t.attempt,t.model,t.needs_human,
    Math.floor((t.age_sec||0)/60),Math.floor((t.in_state_sec||0)/60)];});
  sig.push(Object.keys(questions).map(k=>[k,String(questions[k].question||''),String(questions[k].to||'')]));
  sig.push(lifecycle&&Array.isArray(lifecycle.rows)?lifecycle.rows.map(x=>[x&&x.class,x&&x.owner_loop,x&&x.human,x&&x.next_action,Math.floor(((x&&x.next_at)||0)/60),Math.floor(((x&&x.escalate_at)||0)/60),x&&x.escalation_rung,Math.floor(((x&&x.escalation_at)||0)/60)]):null);
  if(unchanged('failed',sig))return;
  _tqData={rows,cats,questions,lifecycle};
  renderTriage();
}
// ── end triage queue ───────────────────────────────────────────────────
function resubmitFailed(id){
  const j=_failedJobs[id];
  if(!j)return;
  // Pre-fill form but don't cancel the failed job on submit (it's already done)
  _editingJobId=null;
  fillFormFromJob(j);
  setCarryover(j,{parent_job_id:j.id}); // new job is a child of the failed one
  document.getElementById('edit-banner').className='';
  document.getElementById('submit-title').textContent='Resubmit Job';
  if(!_submitOpen)toggleSubmit();
  document.getElementById('f-desc').focus();
  setStatus('Review and submit — failed job will NOT be cancelled (already in terminal state)');
}

async function triageAndResubmit(id){
  const j=_failedJobs[id];
  if(!j||!_myUrn){setStatus('Not registered or job not found',true);return;}
  const r=j.result||{};
  const reason=r.failure_reason||r.stderr||r.error||r.summary||'(no failure detail)';
  const triageDesc=`Triage this failed Hive job and recommend a corrected resubmit.\n\nFailed kind: ${j.kind}\nPriority: ${j.priority}\nEligible: ${(j.eligible_kinds||[]).join(', ')}\n\nOriginal description:\n${j.description||''}\n\nFailure output:\n${String(reason).slice(0,800)}`;
  try{
    // Operator rule: Codex runs only on explicit request — never a default
    // target. Triage is read-only (exempt from the commit gate), so it routes
    // to the zeroclaw workers via the flash route; the old default of the two
    // non-fleet kinds dead-lettered every triage job (2026-10-17).
    const tr=await api('POST','/v1/jobs',{
      submitter_urn:_myUrn,
      kind:'triage:'+(j.kind||'investigation'),
      description:triageDesc,
      priority:Math.min((j.priority||50)+10,100),
      eligible_kinds:['zeroclaw'],
      required_capabilities:['route:flash'],
      repo:j.repo||undefined,
      head_branch:j.head_branch||undefined,
      parent_job_id:j.id,
      project:j.project||undefined,
    });
    setStatus(`✓ Triage job ${tr.id.slice(0,8)} queued — review form below then submit corrected job`);
    // Pre-fill form for the corrected resubmit
    _editingJobId=null;
    fillFormFromJob(j);
    setCarryover(j,{parent_job_id:j.id});
    document.getElementById('edit-banner').className='';
    document.getElementById('submit-title').textContent='Corrected Resubmit (after triage)';
    if(!_submitOpen)toggleSubmit();
    document.getElementById('f-desc').focus();
    await refreshAll();
  }catch(e){setStatus('Triage error: '+e.message,true);}
}

async function dismissFailed(id,e){
  if(e)e.stopPropagation();
  try{
    const ok=await api('PATCH','/v1/jobs/'+id,{status:'cancelled'}).then(()=>true,()=>false);
    delete _failedJobs[id];
    // /v1/hive/triage is cached for a few seconds: drop a cancelled card now, not on the next listing.
    if(ok&&_tqData){_tqData.rows=_tqData.rows.filter(j=>j.id!==id);renderTriage();}
    await refreshAll();
  }catch(_){}
}

function refreshCosts(snap){
  const d=snap.costs;
  if(!d||unchanged('costs',d))return;
  const tot=d.totals||{};
  document.getElementById('cost-totals').innerHTML=
    `<span class="stat">jobs <b>${tot.job_count||0}</b></span>`+
    `<span class="stat">spent <b class="savings">$${(tot.estimated_cost_usd||0).toFixed(4)}</b></span>`;
  const tb=document.querySelector('#cost-tbl tbody');tb.innerHTML='';
  for(const b of (d.buckets||[]).slice(0,8)){
    const r=tb.insertRow();
    r.appendChild(td(esc(b.bucket)));
    r.appendChild(td(b.job_count));
    r.appendChild(td(`<small class="dim">${(b.tokens_in||0).toLocaleString()}/${(b.tokens_out||0).toLocaleString()}</small>`));
    r.appendChild(td('$'+(b.estimated_cost_usd||0).toFixed(4)));
  }
}

function refreshWorkers(snap){
  const d=snap.wstats;
  if(!d||unchanged('workers',d))return;
  const tb=document.querySelector('#wstats-tbl tbody');tb.innerHTML='';
  for(const w of (d.workers||[]).slice(0,15)){
    const parts=(w.urn||'').split(':');
    const lab=parts.length>=4?`${parts[2]}@${parts[3].slice(-10)}`:w.urn;
    const r=tb.insertRow();
    r.appendChild(td(`<small class="dim">${esc(lab)}</small>`));
    r.appendChild(td(esc(w.kind)));
    r.appendChild(td(`<span class="s-done">${w.success_count}</span>`));
    r.appendChild(td(`<span class="s-failed">${w.fail_count}</span>`));
    r.appendChild(td((w.success_pct||0)+'%'));
    r.appendChild(td(w.avg_duration_sec||0));
  }
}

function refreshSchedules(snap){
  const d=snap.sched;
  if(!d||unchanged('schedules',d))return;
  const tb=document.querySelector('#sched-tbl tbody');tb.innerHTML='';
  for(const s of (d.schedules||[])){
    const r=tb.insertRow();
    r.appendChild(td(esc(s.name)));
    r.appendChild(td(s.interval_seconds+'s'));
    r.appendChild(td(s.enabled?'<span class="s-online">on</span>':'<span class="s-offline">off</span>'));
    r.appendChild(td(s.fire_count));
    r.appendChild(td(s.next_fire_at?new Date(s.next_fire_at*1000).toLocaleTimeString():'-'));
  }
}

function loadBar(pct){
  if(pct==null)return '<span class="dim">-</span>';
  const cls=pct<70?'load-ok':pct<90?'load-warn':'load-crit';
  return `<span class="load-bar"><span class="load-bar-fill ${cls}" style="width:${Math.min(100,pct)}%"></span></span>${pct.toFixed(0)}%`;
}

// Hosts list of the current snapshot, shared by the two drill-down tables so
// neither issues its own /v1/hosts request. Null → the table fetches itself.
let _snapHosts=null;
function refreshGpuPool(view){
  const table=document.getElementById('gpu-pool-tbl');
  if(!table)return;
  const engines=view?.engines||[];
  document.getElementById('gpu-pool-state').textContent=view?.mode||'unavailable';
  table.hidden=engines.length===0;
  table.querySelector('tbody').innerHTML=engines.map(engine=>`<tr>
    <td>${esc(engine.name)}</td><td>${engine.slots??'—'}</td><td>${engine.reserve}</td>
    <td>${engine.held_authors}</td><td>${engine.held_reviews}</td><td>${engine.queued}</td>
    <td>${engine.over==null?'unknown':engine.over?'yes':'no'}</td>
  </tr>`).join('');
}

async function refreshGPU(){
  // Accelerator drill-down table. Renders from the shared snapshot (stale hosts
  // filtered here, not by a second /v1/hosts request); fetches only when no
  // snapshot is loaded.
  let hosts=(typeof _snapHosts!=='undefined')?_snapHosts:null;
  if(!Array.isArray(hosts)){
    const d = await api('GET','/v1/hosts?include_stale=false').catch(()=>({hosts:[]}));
    hosts = d.hosts || [];
  }
  hosts = hosts.filter(h => h && !h.stale);
  const rows = [];
  for (const h of hosts) {
    // NPUs arrive in the same list as GPUs with kind 'npu' (name + utilisation
    // where the driver exposes a busy-time counter).
    for (const g of (h.gpus_runtime || [])) {
      rows.push({host: h.host, gpu: g.kind==='npu' ? Object.assign({}, g, {isNpu: true}) : g});
    }
  }
  // Hosts whose watcher predates the NPU rows (has_npu but no kind 'npu' entry): identity-only row.
  for (const h of hosts) {
    if (h.has_npu && !(h.gpus_runtime||[]).some(g => g && g.kind === 'npu')) {
      rows.push({host: h.host, gpu: {vendor: (h.capabilities||[]).includes('xdna') ? 'amd' : 'other', name: (h.capabilities||[]).includes('xdna') ? 'XDNA NPU' : 'NPU', util_pct: null, isNpu: true}});
    }
  }
  const nGpu = rows.filter(r => !r.gpu.isNpu).length, nNpu = rows.length - nGpu;
  document.getElementById('gpu-cnt').textContent = `(${nGpu} GPU${nGpu===1?'':'s'}${nNpu?` \u00b7 ${nNpu} NPU${nNpu===1?'':'s'}`:''} reporting)`;
  if(unchanged('gpu',rows))return;
  const tb = document.querySelector('#gpu-tbl tbody'); tb.innerHTML = '';
  for (const r of rows) {
    const tr = tb.insertRow();
    const g = r.gpu;
    const util = g.util_pct;
    const utilCls = util==null?'load-ok':util<70?'load-ok':util<90?'load-warn':'load-crit';
    const utilCell = `<span class="load-bar" style="width:60px"><span class="load-bar-fill ${utilCls}" style="width:${util||0}%"></span></span> ${util==null?'-':util.toFixed(0)+'%'}`;
    const mu = g.mem_used_mib, mt = g.mem_total_mib;
    const memPct = (mu!=null && mt && mt>0) ? (100*mu/mt) : null;
    const memCls = memPct==null?'load-ok':memPct<70?'load-ok':memPct<90?'load-warn':'load-crit';
    // APUs (Radeon 780M etc.): mem_* is VRAM+GTT; label the shared pool as 'shared'
    // with the GTT figure so a loaded model in system RAM is visible.
    let memLabel = (mu!=null && mt!=null) ? `${(mu/1024).toFixed(1)}/${(mt/1024).toFixed(1)} GiB` : '-';
    if (g.unified_memory && mu!=null && mt!=null) {
      const gttU = g.gtt_used_mib!=null ? `${(g.gtt_used_mib/1024).toFixed(1)}G GTT` : 'GTT shared';
      memLabel = `${(mu/1024).toFixed(1)}/${(mt/1024).toFixed(1)} GiB <small class="dim">shared ${gttU}</small>`;
    }
    const memCell = (mu!=null && mt!=null && mt>0) ? `<span class="load-bar" style="width:60px" title="${esc(g.unified_memory?'APU shared memory: VRAM+GTT (system RAM)':'VRAM')}"><span class="load-bar-fill ${memCls}" style="width:${memPct||0}%"></span></span> ${memLabel}` : '-';
    const temp = g.temp_c, tempColor = temp==null?'#8b949e':temp<70?'#7ee787':temp<85?'#9e6a03':'#da3633';
    const tempCell = temp==null ? '-' : `<span style="color:${tempColor}">${temp.toFixed(0)}°C</span>`;
    const power = g.power_w, powerCell = power==null||power===0 ? '-' : `${power.toFixed(0)}W`;
    // Vendor is identity, not health — render it as a neutral text badge.
    // Red/green dots here made healthy AMD GPUs (HYDRA/ACHILLES) read as failures.
    const vendor = (g.vendor||'other').toLowerCase();
    const vendorLabel = (g.isNpu?'NPU ':'')+(vendor==='nvidia'?'NVIDIA':vendor==='amd'?'AMD':vendor==='intel'?'Intel':esc(g.vendor||'GPU'));
    const vendorBadge = `<span class="gpu-vendor">${vendorLabel}</span>`;
    // Health dot: green when this GPU reported runtime metrics in the latest
    // heartbeat (row present with a real util_pct), grey when no runtime data.
    const healthDot = util!=null ? '<span class="gpu-health-dot gpu-health-ok" title="reporting runtime metrics"></span>' : '<span class="gpu-health-dot gpu-health-none" title="no runtime data"></span>';
    tr.appendChild(td(`<b>${esc(r.host)}</b>`));
    tr.appendChild(td(`${healthDot} ${vendorBadge} <small class="dim">${esc(g.name||g.vendor||'?')}</small>`));
    tr.appendChild(td(utilCell));
    tr.appendChild(td(memCell));
    tr.appendChild(td(tempCell));
    tr.appendChild(td(powerCell));
  }
}

async function refreshHosts(){
  // Host inventory drill-down table (all columns). Renders from the shared snapshot.
  let hosts=(typeof _snapHosts!=='undefined')?_snapHosts:null;
  if(!Array.isArray(hosts)){
    const d=await api('GET','/v1/hosts?include_stale=true').catch(()=>({hosts:[]}));
    hosts=d.hosts||[];
  }
  if(!showOfflineHosts())hosts=hosts.filter(h=>!h.stale&&h.status!=='offline'&&h.status!=='stale');
  if(unchanged('hosts',hosts))return;
  const tb=document.querySelector('#hosts-tbl tbody');tb.innerHTML='';
  for(const h of hosts){
    const r=tb.insertRow();
    if(h.stale)r.className='host-row-stale';
    // host name + OS
    const osTag=h.os==='Darwin'?'🍎':h.arch==='aarch64'||h.arch==='arm64'?'🦾':'🐧';
    r.appendChild(td(`${osTag} <b>${esc(h.host)}</b>${h.stale?` <small class="dim">(stale ${h.age_s}s)</small>`:''}`));
    // cpu
    const cpuStr=h.cpu_model
      ?(h.cpu_model.replace(/\s+/g,' ').replace(/Intel\(R\)|AMD |Apple /gi,'').slice(0,28)+(h.cpu_threads?` ×${h.cpu_threads}`:''))
      :(h.cpu_threads?`${h.cpu_threads} threads`:'-');
    r.appendChild(td(`<small class="dim">${esc(cpuStr)}</small>`));
    // RAM
    r.appendChild(td(h.ram_gb!=null?h.ram_gb+'GB':'-'));
    // distro and kernel (operator 2026-11-17: the dash must show the Linux distro running and the kernel)
    r.appendChild(td(h.distro?`<small title="${esc(h.distro)}">${esc(String(h.distro).replace(/ GNU\/Linux/,'').slice(0,30))}</small>`:'<small class="dim">-</small>'));
    r.appendChild(td(h.kernel?`<small class="dim" title="${esc((h.os||'')+' kernel '+h.kernel)}">${esc(String(h.kernel).slice(0,26))}</small>`:'-'));
    // GPU
    const gpus=(h.gpus||[]);
    const gpuStr=gpus.length?gpus.map(g=>g.kind==='npu'?(g.name||'NPU'):(g.name||(g.vendor+' gpu'))).join(', ').slice(0,48):'-';
    r.appendChild(td(`<small class="dim" title="${esc(gpuStr)}">${esc(gpuStr)}</small>`));
    // load avg
    const load=h.load_1min;
    const threads=h.cpu_threads||h.cpu_count||1;
    const loadPct=load!=null?Math.round(100*load/threads):null;
    r.appendChild(td(load!=null?`${load.toFixed(2)}${loadPct!=null?' ('+loadBar(loadPct)+')':''}`:'-'));
    // CPU%
    r.appendChild(td(loadBar(h.cpu_used_pct)));
    // RAM%
    r.appendChild(td(loadBar(h.ram_used_pct)));
    // Volumes (multi-mount support)
    const vols=h.volumes||[];
    if(vols.length){
      const cell=document.createElement('td');
      cell.style.fontSize='.78em';
      // Horizontal chip rendering — eliminates vertical list jitter.
      // Tightened color thresholds: red<5GB free, orange<10GB free, green≥10GB.
      const CHIP_CAP = 4;
      const shown = vols.slice(0, CHIP_CAP);
      const overflow = vols.length - shown.length;
      const chips = shown.map(v=>{
        const used = v.used_pct || 0;
        const free = v.free_gb || 0;
        const total = v.total_gb || 0;
        const barCls = used<70?'load-ok':used<90?'load-warn':'load-crit';
        // Smart color: small system partitions (/boot, /boot/efi, /efi) are 1-2GB
        // total — never trigger "low free GB" alerts on them. Use percentage instead.
        const isSysMount = /^\/boot(\/efi)?$|^\/efi$|^\/sys|^\/run/.test(v.mount||'');
        const dColor = isSysMount
          ? (used>90?'#da3633':used>75?'#9e6a03':'#7ee787')
          : (free<5?'#da3633':free<10?'#9e6a03':'#7ee787');
        const mount = (v.mount||'').length > 18 ? '…'+v.mount.slice(-17) : (v.mount||'');
        return `<span title="${esc(v.mount)} — ${used.toFixed(0)}% used, ${free.toFixed(1)} GB free of ${total.toFixed(0)} GB" style="display:inline-block;border:1px solid #30363d;border-radius:3px;padding:.1em .35em;margin:.05em .15em .05em 0;background:#0d1117;white-space:nowrap"><span style="color:#a5d6ff">${esc(mount)}</span> <span style="color:${dColor}">${free.toFixed(1)}/${total.toFixed(0)}GB</span></span>`;
      }).join('');
      const moreTag = overflow > 0 ? `<span title="${overflow} more mounts not shown" class="dim" style="font-size:.85em">+${overflow}</span>` : '';
      cell.innerHTML = chips + moreTag;
      cell.style.lineHeight = '1.8';
      cell.style.whiteSpace = 'normal';
      r.appendChild(cell);
    } else {
      // Fallback to legacy single-volume field if volumes[] empty
      var dfg=h.srv_free_gb; var dColor=dfg==null?'#8b949e':dfg<10?'#da3633':dfg<25?'#9e6a03':'#7ee787';
      r.appendChild(td(dfg!=null?'<span style="color:'+dColor+'">'+dfg.toFixed(1)+'GB free</span>':'-'));
    }
    // caps (brief)
    const caps=(h.capabilities||[]).filter(c=>!['system','host'].includes(c)).slice(0,6);
    r.appendChild(td(caps.map(c=>`<span class="dim" style="font-size:.72em;border:1px solid #30363d;border-radius:3px;padding:.05em .25em">${esc(c)}</span>`).join(' ')));
    // heartbeat age
    const ageClass=h.age_s>60?'s-failed':h.age_s>30?'s-claimed':'s-online';
    r.appendChild(td(`<span class="${ageClass}">${h.age_s}s</span>`));
  }
}

// ── refresh scheduling ────────────────────────────────────────────────
// ONE in-flight refreshAll at a time; SSE events and the poll both funnel
// through scheduleRefresh() which coalesces bursts into a single run.
let _refreshing=false, _refreshQueued=false, _refreshTimer=null;
function scheduleRefresh(delay=350){
  if(_refreshTimer)clearTimeout(_refreshTimer);
  _refreshTimer=setTimeout(()=>{_refreshTimer=null;refreshAll();},delay);
}
// ── shared snapshot ──────────────────────────────────────────────────
// Every panel renders from ONE snapshot per refresh cycle: each bus endpoint
// is fetched exactly once (15 required GETs + 5 optional control-plane feeds;
// the per-panel fetches used to issue 15, with /v1/agents and /v1/hosts each
// requested twice, and the doctor card fetched /v1/hive/status on its own).
// Optional feeds (GET /v1/cp/*) may not exist yet: a 404 is remembered for
// ten minutes so an old bus is asked once, not every 15 s, and the panel
// that reads the feed derives what it can from the rest of the snapshot.
const _absent=Object.create(null);
function optGet(p){
  if(_absent[p]&&Date.now()-_absent[p]<600000)return Promise.resolve(false);
  return api('GET',p).then(d=>{delete _absent[p];return d;}).catch(e=>{if(e&&e.status===404){_absent[p]=Date.now();return false;}return null;});
}
// The open tab decides which feeds a cycle fetches (operator 2026-11-12: hidden panels are not polled).
// FEED_TABS maps a feed (by path prefix) to the tabs that read it; a feed not listed is a status-strip feed and
// is fetched on every cycle. A feed skipped this cycle keeps its last answer (snapMerge), so switching to a tab
// renders at once from what is known and the next cycle refreshes it.
const FEED_TABS=[
  [/^\/v1\/jobs\?status=done/,['jobs']],
  [/^\/v1\/stats\/costs/,['fleet']],
  [/^\/v1\/stats\/workers/,['fleet']],
  [/^\/v1\/stats\/providers$/,['fleet']],
  [/^\/v1\/stats\/provider-facts$/,['fleet']],
  [/^\/v1\/stats\/spend$/,['fleet']],
  [/^\/v1\/cp\/gpu-pool$/,['fleet']],
  [/^\/v1\/slots$/,['fleet']],
  [/^\/v1\/schedules/,['jobs']],
  [/^\/v1\/hive\/status/,['control','delivery']],
  [/^\/v1\/cp\/lifecycle/,['attention','control']],
  [/^\/v1\/cp\/questions/,['attention']],
  [/^\/v1\/cp\/loops/,['control','delivery']],
  [/^\/v1\/cp\/lanes/,['delivery']],
  [/^\/v1\/cp\/decisions/,['control']],
  [/^\/v1\/mnemos\/servers/,['fleet']],
  [/^\/v1\/work-items\?completed=true/,['attention','jobs']],
  [/^\/v1\/cp\/upstream/,['delivery']],
  // The triage board is a panel of the Attention tab, not a status-strip feed: it is
  // fetched only while a tab that reads it is open (operator 2026-11-28). The
  // Delivery tab reads its rows too (the merge lanes and the review-and-merge
  // flow fall back to them when /v1/cp/lanes and /v1/cp/overview are absent).
  [/^\/v1\/hive\/triage/,['attention','delivery']],
];
// ── per-feed cadence (operator 2026-11-28) ─────────────────────────────
// The board used to move 20 MB every 15 s: one refresh fetched the whole triage
// board (4.2 MB), the whole done-jobs list (11.7 MB) and the needs-review and
// failed lists, twice over. A feed may now carry its own poll interval: the
// heavy, slowly-changing feeds are read once a minute instead of every cycle,
// and a feed that is not due keeps its last answer (snapMerge), so nothing on
// screen changes.
const FEED_INTERVAL=[
  // The triage board: 10 s to build, 4.2 MB. The Attention tab only.
  [/^\/v1\/hive\/triage/,60000],
  // The failure lists: they only change when a worker fails a job.
  [/^\/v1\/jobs\?status=needs-review/,60000],
  [/^\/v1\/jobs\?status=failed/,60000],
  // The done-jobs list: the Recent Completions board shows the newest rows.
  [/^\/v1\/jobs\?status=done/,60000],
];
// The tabs that own a slow feed: opening one of them asks for the feed at
// once, so a reader who opens the panel waits for a fresh answer instead of
// for the poll interval to run out. A feed that is not owned by the opened tab
// keeps its last answer.
const FEED_OWNER_TABS=[
  [/^\/v1\/hive\/triage/,['attention','delivery']],
  [/^\/v1\/jobs\?status=needs-review/,['attention']],
  [/^\/v1\/jobs\?status=failed/,['attention']],
  [/^\/v1\/jobs\?status=done/,['jobs']],
];
// The interval a feed is polled at; feeds not listed keep the board's own cycle.
function feedIntervalMs(path){
  for(const [re,ms] of FEED_INTERVAL)if(re.test(path))return ms;
  return 0;
}
// The tabs that own a slow feed (empty: no tab opens it, it is a strip feed).
function feedOwnerTabs(path){
  for(const [re,tabs] of FEED_OWNER_TABS)if(re.test(path))return tabs;
  return null;
}
// When each slow feed was last asked for, whether a request for it is still in
// flight, and whether a tab asked for it to be refreshed.
//
// The in-flight flag closes the window between asking for a feed and its answer
// arriving: a second cycle that starts while the first one is still waiting
// (the triage board alone takes 10.1 s to build) must not open a second
// request for the same feed. The timestamp is stamped when the request goes
// out, so the interval is measured from the ask, not from the answer.
//
// Only the SLOW feeds are tracked, so these tables hold a handful of entries
// and never grow with the number of cycles.
const _feedAt=Object.create(null);
const _feedBusy=Object.create(null);
const _feedForce=Object.create(null);
// The slow feeds the board knows about. The tables above hold one entry per
// feed, never one per cycle, so they cannot grow with the number of cycles.
const _feedSlow=Object.create(null);
function feedDue(path,now){
  const ms=feedIntervalMs(path);
  if(!ms)return true;               // the fast feeds keep the board's own cycle
  if(_feedBusy[path])return false;   // one request per slow feed at a time
  if(_feedForce[path])return true;  // a tab asked for it: ask again now
  const at=_feedAt[path];
  return !(typeof at==='number')||(now-at)>=ms;
}
function feedMarked(path,now){
  const ms=feedIntervalMs(path);
  if(!ms)return;                    // the fast feeds are not tracked at all
  _feedAt[path]=now;
  _feedBusy[path]=true;
  _feedSlow[path]=true;
  delete _feedForce[path];
}
function feedSettled(path){
  delete _feedBusy[path];
}
// A slow feed that failed was not answered: it is due again on the next cycle and the panel keeps the
// last good answer (SNAP_SKIP). The fast feeds keep their old behaviour (a failure is null).
function feedFailed(path){
  if(!feedIntervalMs(path))return null;
  delete _feedAt[path];
  return SNAP_SKIP;
}
// A tab that was just opened asks for the slow feeds it owns at once. The next
// cycle fetches them (feedDue sees the flag); a feed with a request in flight
// is left alone, because that request is the fresh answer the reader waits for.
function feedForceTab(tab){
  if(typeof tab!=='string')return;
  for(const path in _feedSlow){
    const tabs=feedOwnerTabs(path);
    if(!tabs||tabs.indexOf(tab)<0)continue;
    if(_feedBusy[path])continue;
    _feedForce[path]=true;
  }
}
function feedWanted(path,tab){
  if(typeof tab!=='string')return true; // no tab bar: fetch everything, as before
  for(const [re,tabs] of FEED_TABS)if(re.test(path))return tabs.indexOf(tab)>=0;
  return true;
}
const SNAP_SKIP=Object.freeze({skipped:true});
let _snapRaw=[];
// The last agents answer (the tool agents: the Codex and Claude Code sessions).
// Kept beside the raw snapshot so a cycle that did not ask for the feed still
// carries the list it read last: the fleet model and the tool-agent boxes then
// read the same list on every tab, whatever the cycle fetched.
let _agentsLast=null;
// A skipped feed answers with its last value; a failure (null) is never cached, so it is counted once.
function snapMerge(raw){
  return raw.map((x,i)=>{if(x===SNAP_SKIP)return _snapRaw[i];_snapRaw[i]=x===null?undefined:x;return x;});
}
function loadSnapshot(){
  const tab=typeof _activeTab==='string'?_activeTab:null;
  const now=Date.now();
  // A feed that is not due yet keeps its last answer (snapMerge) and is not asked again.
  // The busy flag is released when the answer arrives (or fails), so the next
  // cycle may ask again once the interval has run out.
  const get=p=>{
    if(!feedWanted(p,tab))return Promise.resolve(SNAP_SKIP);
    if(!feedDue(p,now))return Promise.resolve(SNAP_SKIP);
    feedMarked(p,now);
    // The busy flag is released in finally(), so a failed request never leaves
    // the feed marked as in flight (it would never be asked for again).
    return api('GET',p).catch(()=>feedFailed(p)).then(v=>v).finally(()=>{feedSettled(p);});
  };
  const opt=p=>{
    if(!feedWanted(p,tab))return Promise.resolve(SNAP_SKIP);
    if(!feedDue(p,now))return Promise.resolve(SNAP_SKIP);
    feedMarked(p,now);
    // An optional feed that fails must not take the whole snapshot down with
    // it: the panel that reads it derives what it can from the rest.
    return optGet(p).catch(()=>feedFailed(p)).then(v=>v).finally(()=>{feedSettled(p);});
  };
  const jobsOf=(d,st)=>((d&&d.jobs)||[]).map(j=>{if(j&&!j.status)j.status=st;return j;});
  // /v1/hosts carries the agent pools (DSH-11); /v1/agents is asked only of a bus whose hosts feed does not.
  const hostsP=get('/v1/hosts?include_stale=true');
  // ONE agents request per cycle (operator 2026-11-28). The board used to ask for
  // /v1/agents?status=online AND /v1/agents?status=online&view=tools: the bus has
  // no `view` parameter (hive/bus/routers/agents.py takes status, kind, host,
  // runtime, pid, cost_tier and include_offline), so both answers were the same
  // 294 KB document. ONE answer now serves both readers: the fleet model and
  // the tool-agent boxes (the Codex / Claude Code sessions).
  //
  // It is asked for at most once per cycle, and only when a reader needs it:
  // the Fleet tab shows the tool-agent boxes and always asks; a tab whose hosts
  // feed carries the agent pools reads the pools (the strip's worker tile) and
  // needs no answer of its own. The last answer is kept (_agentsLast), so the
  // list the snapshot carries is the same on every tab, and the merge below
  // never depends on which tab the cycle ran for.
  const agentsP=hostsP.then(h=>{
    const pools=(typeof fleetAgentsFromHosts==='function')?fleetAgentsFromHosts(h):null;
    if(Array.isArray(pools)&&tab!=='fleet')return SNAP_SKIP;
    return get('/v1/agents?status=online').then(a=>{
      if(a&&Array.isArray(a.agents))_agentsLast=a.agents;
      return a;
    });
  });
  return Promise.all([
    agentsP,
    hostsP,
    get('/v1/jobs?status=queued&limit=250'),
    get('/v1/jobs?status=offered&limit=25'),
    get('/v1/jobs?status=running&limit=200'),
    get('/v1/jobs?status=claimed&limit=200'),
    get('/v1/jobs?status=done&limit=20'),
    get('/v1/jobs?status=dead-letter&limit=100'),
    get('/v1/jobs?status=failed&limit=100'),
    get('/v1/jobs?status=needs-review&limit=100'),
    get('/v1/stats/costs?group_by=provider&since_hours=24'),
    get('/v1/stats/workers?top_n=20'),
    get('/v1/schedules'),
    get('/v1/hive/triage?limit=100'),
    get('/v1/hive/status'),
    opt('/v1/cp/lifecycle'),
    opt('/v1/cp/questions'),
    opt('/v1/cp/loops'),
    opt('/v1/cp/lanes'),
    opt('/v1/cp/decisions'),
    opt('/v1/mnemos/servers'),
    opt('/v1/work-items?completed=true&limit=15'),
    opt('/v1/work-items?completed=false&limit=50'),
    opt('/v1/cp/overview'),
    opt('/v1/cp/upstream'),
    // failed_completion (a done without its evidence) is a failure the operator must see:
    // fetched and folded into the failed list (audit 2026-11-11, M21); optional on an older bus
    opt('/v1/jobs?status=failed_completion&limit=50'),
    opt('/v1/cp/gpu-pool'),
    opt('/v1/slots'),
    // Provider visibility (2026-11-21): the per-family job summary, the
    // operator-recorded plan facts, and the metered spend state (collector).
    opt('/v1/stats/providers'),
    opt('/v1/stats/provider-facts'),
    opt('/v1/stats/spend'),
    // The threshold warning is visible on every tab. This small feed has no per-job details.
    opt('/v1/stats/spend/weekly'),
  ]).then(snapMerge).then(r=>({
    failures:r.filter(x=>x===null).length,
    agents:(()=>{
      // ONE agents answer serves both readers (operator 2026-11-28): the fleet
      // model (the pools the hosts feed carries) and the tool-agent boxes (the
      // Codex / Claude Code sessions). The two sources are MERGED, never one
      // substituted for the other:
      //
      //   base = the pools the hosts feed carries (DSH-11: the worker pools per
      //          host, with their verify-only capabilities). Null on an older
      //          bus that does not serve them.
      //   live = the tool agents from the ONE agents answer (_agentsLast: the
      //          answer of this cycle, or the last one when this cycle did not
      //          ask). Their urn is what the virtual host boxes show.
      //
      // The pools come first (they describe the workers) and the tool agents
      // that the pools do not already describe are added, deduplicated by urn.
      // The merged list does not depend on which tab the cycle ran for.
      const live=Array.isArray(r[0]&&r[0].agents)?r[0].agents:(Array.isArray(_agentsLast)?_agentsLast:null);
      const pools=(typeof fleetAgentsFromHosts==='function')?fleetAgentsFromHosts(r[1]):null;
      const base=Array.isArray(pools)?pools:null;
      if(!base)return live;                     // no pools: the answer is the list
      if(!live||!live.length)return base;       // no answer (yet): the pools are the list
      const out=base.slice(),seen=new Set(out.map(a=>a&&a.urn));
      for(const a of live){
        if(!a)continue;
        const k=String(a.kind||'').toLowerCase();
        if(k!=='codex'&&k!=='claude-code')continue;
        if(seen.has(a.urn))continue;
        out.push(a);seen.add(a.urn);
      }
      return out;
    })(),
    hosts:(r[1]&&r[1].hosts)||[],
    hideOfflineAfterS:r[1]&&r[1].hide_offline_after_s,
    queued:jobsOf(r[2],'queued'),offered:jobsOf(r[3],'offered'),
    running:jobsOf(r[4],'running'),claimed:jobsOf(r[5],'claimed'),
    done:jobsOf(r[6],'done'),doneRaw:r[6]||{},
    deadLetter:jobsOf(r[7],'dead-letter'),failed:jobsOf(r[8],'failed').concat(jobsOf(r[25],'failed_completion')),needsReview:jobsOf(r[9],'needs-review'),
    costs:r[10],wstats:r[11],sched:r[12],triage:r[13],
    status:r[14],cpLifecycle:r[15]||null,cpQuestions:r[16]||null,cpLoops:r[17]||null,cpLanes:r[18]||null,
    cpDecisions:r[19]||null,mnemosServers:r[20]||null,workItems:r[21]||null,workItemsActive:r[22]||null,
    cpOverview:r[23]||null,cpUpstream:r[24]||null,gpuPool:r[26]||null,providerSlots:r[27]||null,
    providerSummary:r[28]||null,providerFacts:r[29]||null,spendStats:r[30]||null,weeklyBudget:r[31]||null,
    cpPanel:String(window.HIVE_DASHBOARD_CP_PANEL??'1').trim()!=='0',
  }));
}
// ── status strip ─────────────────────────────────────────────────────
// Five tiles, five seconds: is work flowing · what is waiting · worker capacity
// · what is stuck · which hosts are unhealthy. Levels: ok / warn / crit.
function setTile(id,level,value,sub){
  const t=document.getElementById(id); if(!t)return;
  t.className='st-tile st-'+level;
  t.querySelector('.st-value').textContent=value;
  t.querySelector('.st-sub').textContent=sub;
}
function stripModel(snap){
  const fleet=buildFleetModel(snap.agents,[...(snap.running||[]),...(snap.claimed||[])],snap.hosts);
  const now=Date.now()/1000;
  const totW=fleet.list.reduce((n,h)=>n+h.total,0), totB=fleet.list.reduce((n,h)=>n+h.busy,0);
  const buildingHosts=fleet.list.filter(h=>h.building);
  // idle capacity = workers that are neither busy nor gated by a build
  const idleW=totW-totB-buildingHosts.reduce((n,h)=>n+(h.total-h.busy),0);
  const nRun=(snap.running||[]).length,nCl=(snap.claimed||[]).length,nQ=(snap.queued||[]).length,nOff=(snap.offered||[]).length;
  const oldestQ=(snap.queued||[]).reduce((m,j)=>j.started_at&&(!m||j.started_at<m)?j.started_at:m,0);
  const nDL=(snap.deadLetter||[]).length,nF=(snap.failed||[]).length,nNR=(snap.needsReview||[]).length;
  const crit=fleet.list.filter(h=>h.health.level==='crit'),warn=fleet.list.filter(h=>h.health.level==='warn'),stale=fleet.list.filter(h=>h.health.level==='stale');
  const stalled=nQ>0&&nRun+nCl===0;
  const wn=typeof wiStripNotes==='function'?wiStripNotes(snap):{flow:'',queue:'',stuck:''};
  // STUCK = work items in classes that need someone (tqStuckSummary), not raw job lists: those counted
  // reports and items simply waiting in the review pipeline. Raw lists only on an old bus with no triage feed.
  const tqRows=snap.triage&&Array.isArray(snap.triage.rows)?snap.triage.rows:null;
  const ts=tqRows?tqStuckSummary(tqRows):null;
  // the bus's own per-work-item flow count (repo + branch root) wins when it serves one
  const tf=snap.triage&&snap.triage.flow;
  if(ts&&tf&&typeof tf.stuck==='number'){ts.stuck=tf.stuck;ts.human=tf.needs_you||0;ts.pipeline=(tf.waiting||0)+(tf.active||0);}
  // the bus's work-item overview is the one source for STUCK when it serves it (GET /v1/cp/overview)
  const ov=typeof ovFeed==='function'?ovFeed(snap):null;
  // a running/claimed job past its claim lease: its worker stopped renewing it (DSH-08)
  const overdue=typeof leaseOverdue==='function'?leaseOverdue([...(snap.running||[]),...(snap.claimed||[])],now):[];
  return {
    flow:{level:stalled?(idleW>0?'crit':'warn'):(overdue.length?'warn':'ok'),value:`${nRun} running`,
      sub:`${nCl} claimed${overdue.length?` · ${overdue.length} past lease`:''}${stalled?(idleW>0?' · queue not draining with idle workers':' · no free capacity'):''}${wn.flow?' · '+wn.flow:''}`},
    queue:{level:nQ===0?'ok':(now-oldestQ>600&&idleW>0)?'warn':'ok',value:`${nQ} queued`,
      sub:(wn.queue?wn.queue+' · ':'')+(nQ?`${nOff} offered · oldest ${relTime(oldestQ)}`:(nOff?`${nOff} offered`:'queue clear'))},
    workers:{level:totW===0?'crit':'ok',value:`${totB}/${totW} busy`,
      sub:`${fleet.list.filter(h=>h.total).length} hosts${buildingHosts.length?` · ${buildingHosts.length} building`:''}${fleet.degraded?' · agents unavailable':''}`},
    stuck:ov?ovStuckTile(ov,nDL):tqRows?{level:nDL?'crit':ts.stuck?'warn':'ok',value:ts.stuck?`${ts.stuck} stuck`:'nothing stuck',
      sub:`${ts.human} need you · ${ts.pipeline} in review pipeline${nDL?` · ${nDL} dead-letter`:''}`}
      :{level:nDL?'crit':(nF+nNR)?'warn':'ok',value:(nDL+nF+nNR)?`${nDL+nF+nNR} stuck`:'nothing stuck',
      sub:(wn.stuck?wn.stuck+' · jobs: ':'')+`${nDL} dead · ${nF} failed · ${nNR} review`},
    hosts:{level:crit.length?'crit':(warn.length||stale.length)?'warn':'ok',value:crit.length?`${crit.length} unhealthy`:'hosts ok',
      sub:crit.length?crit.map(h=>h.host).join(', '):`${fleet.list.filter(h=>h.sys&&!h.sys.stale).length} live · ${warn.length} warn · ${stale.length} stale`},
  };
}
function renderStatusStrip(snap){
  const m=stripModel(snap);
  if(unchanged('strip',m))return;
  for(const k of Object.keys(m))setTile('st-'+k,m[k].level,m[k].value,m[k].sub);
}
// A failed or stale feed is never a healthy zero: say it plainly and when.
function feedHealthNote(snap,now){
  if(snap&&snap.failures)return ` · ${snap.failures} feed${snap.failures===1?'':'s'} unavailable as of ${new Date().toLocaleTimeString()}`;
  const at=lsNum(snap&&snap.cpOverview&&snap.cpOverview.generated_at);
  if(at!==null&&now-at>300)return ' · overview stale as of '+new Date(at*1000).toLocaleTimeString();
  return '';
}
// The last snapshot, so a tab switch renders at once (refreshAll(_lastSnap)) before the next cycle.
let _lastSnap=null;
// refreshAll() fetches a snapshot and renders; refreshAll(snap) renders the given snapshot without fetching.
async function refreshAll(cached){
  if(_refreshing){_refreshQueued=true;return;}
  _refreshing=true;
  const live=!(cached&&typeof cached==='object');
  if(live)document.getElementById('meta-time').textContent=`last refresh ${new Date().toLocaleTimeString()} · auto 15s`;
  try{
    const snap=live?await loadSnapshot():cached;
    _lastSnap=snap;
    _snapHosts=snap.hosts;
    const errs=[];
    // [tab, step]: '*' renders on every tab (the strip and the tab badges); the others only while their tab
    // is open (operator 2026-11-12). A hidden tab keeps its last render until it is opened again.
    const tab=typeof _activeTab==='string'?_activeTab:'*';
    const steps=[
      ['*',()=>renderWeeklyBudget(snap.weeklyBudget,(snap.spendStats||{}).plans)],['*',()=>renderStatusStrip(snap)],['*',()=>renderTabBadges(snap)],
      ['attention',()=>refreshFailed(snap)],['attention',()=>refreshAborted(snap)],
      ['control',()=>refreshControlLoops(snap)],['control',()=>refreshCpPanel(snap,{cp_panel:snap.cpPanel,now:Date.now()/1000})],
      ['control',()=>refreshLifecycle(snap)],
      ['delivery',()=>refreshMergePass(snap)],['delivery',()=>refreshUpstream(snap)],
      ['fleet',()=>refreshFleet(snap)],['fleet',()=>refreshGpuPool(snap.gpuPool)],['fleet',()=>renderProviderSlots(snap.providerSlots)],['fleet',()=>renderProviderCards(snap,document.getElementById('provider-cards'))],['fleet',()=>refreshGPU()],['fleet',()=>refreshHosts()],
      ['fleet',()=>refreshMnemosServers(snap,{now:Date.now()/1000})],['fleet',()=>refreshCosts(snap)],['fleet',()=>refreshWorkers(snap)],
      ['fleet',()=>renderFleetSummary(snap)],
      ['jobs',()=>refreshJobs(snap)],['jobs',()=>refreshRunning(snap)],['jobs',()=>refreshResults(snap)],['jobs',()=>refreshSchedules(snap)],
      ['*',()=>afterTabRender(tab)],
    ];
    for(const [t,st] of steps){if(t!=='*'&&tab!=='*'&&t!==tab)continue;try{await st();}catch(e){errs.push(String(e&&e.message||e));}}
    noteBusResult(!(snap.failures||errs.length));
    const down=busDownText();
    if(live&&(snap.failures||errs.length||down))document.getElementById('meta-time').textContent=
      `last refresh ${new Date().toLocaleTimeString()}${feedHealthNote(snap,Date.now()/1000)}${errs.length?' · render error: '+errs[0]:''}${down?' · '+down:''}`;
  }catch(e){
    if(live){noteBusResult(false);const d2=busDownText();document.getElementById('meta-time').textContent='error: '+e+(d2?' · '+d2:'');}
    else document.getElementById('meta-time').textContent='error: '+e;
  }
  finally{
    _refreshing=false;
    if(_refreshQueued){_refreshQueued=false;scheduleRefresh(150);}
  }
}


// ── SSE live events ───────────────────────────────────────────────────
const evDiv=document.getElementById('events');
function evLine(s){
  const d=document.createElement('div');d.className='ev';d.innerHTML=s;
  evDiv.insertBefore(d,evDiv.firstChild);
  while(evDiv.children.length>40)evDiv.removeChild(evDiv.lastChild);
}
function showBusEvent(d){
  // Events can contain unstructured legacy payloads. Always show their kind.
  const p=d.payload && typeof d.payload==='object' ? d.payload : {};
  const short=typeof p.id==='string'?p.id.slice(0,8):'';
  let detail='';
  if(typeof p.claimed_by==='string')detail+=` by ${p.claimed_by.split(':').slice(2,4).join('@')}`;
  if(typeof p.cost_saved_usd==='number')detail+=` (cache saved $${p.cost_saved_usd.toFixed(4)})`;
  evLine(`<span class="ek">${esc(d.kind)}</span> ${short?esc(short)+'…':''} ${esc(detail)}`);
  if(String(d.kind||'').startsWith('job.') || d.kind==='message') scheduleRefresh();
}

function initSSE(){
  // sessionStorage survives a page reload and keeps each tab's delivery independent.
  const key='hive-event-cursor';
  let cursor='', source=null, retry=null, stopped=false, lastNotice='', attempt=0, recover=false;
  try{cursor=sessionStorage.getItem(key)||'';}catch(_){}
  const legacy=()=>/^\d+$/.test(cursor);
  const save=value=>{
    cursor=value;
    try{sessionStorage.setItem(key,value);}catch(_){}
  };
  const notice=message=>{
    if(message!==lastNotice)evLine('<span class="status-warn">'+esc(message)+'</span>');
    lastNotice=message;
  };
  function close(){
    if(source)source.close();
    source=null;
  }
  function later(delay){
    clearTimeout(retry);
    if(!stopped)retry=setTimeout(connect,delay);
  }
  function follow(v2){
    clearTimeout(retry);
    close();
    const path=v2?'/v2/events?after='+encodeURIComponent(cursor):
      '/v1/events'+(legacy()?'?since_id='+encodeURIComponent(cursor):'');
    const current=new EventSource(BUS+path);
    source=current;
    const reconnect=()=>{
      if(source!==current)return;
      close();
      notice('Event stream disconnected. Reconnecting from the last delivered event.');
      later(2000);
    };
    current.onmessage=frame=>{
      if(source!==current)return;
      try{
        const d=JSON.parse(frame.data);
        if(v2 && (!frame.lastEventId || d.cursor!==frame.lastEventId))throw Error('inconsistent event cursor');
        showBusEvent(d);
        if(frame.lastEventId)save(frame.lastEventId);
        lastNotice='';
      }catch(_){reconnect();}
    };
    current.onerror=reconnect;
    current.addEventListener('stream-error',reconnect);
    if(!v2)later(60000); // An already-connected legacy tab also discovers a later migration.
  }
  async function connect(){
    // A legacy source ID cannot account for smaller IDs committed later.
    const numeric=legacy() && !recover, mine=++attempt;
    const query=numeric?'&legacy_since_id='+encodeURIComponent(cursor):cursor && !recover?'&after='+encodeURIComponent(cursor):'';
    try{
      const data=await api('GET','/v2/events/log?limit=100'+query);
      if(stopped || mine!==attempt)return;
      if(typeof data.cursor!=='string' || !data.cursor.startsWith('v2.') || !Array.isArray(data.events)){
        throw Error('invalid event publication page');
      }
      close();
      if(numeric){
        evDiv.replaceChildren();
        notice('Migrated the event stream. Replaying retained events.');
      }
      for(const d of data.events){
        if(typeof d.cursor!=='string' || !d.cursor.startsWith('v2.'))throw Error('invalid event cursor');
        showBusEvent(d);
        save(d.cursor);
      }
      // Even an empty page supplies a generation-qualified, retained checkpoint.
      save(data.cursor);
      recover=false;
      lastNotice='';
      follow(true);
    }catch(error){
      if(stopped || mine!==attempt)return;
      if(error.status===404 && !recover && (!cursor || legacy())){
        if(!source)follow(false);
        else later(60000);
        return;
      }
      close();
      if((error.status===400 || error.status===422) && cursor && !recover){
        recover=true; // Keep the saved value until a fresh v2 page supplies its replacement.
        evDiv.replaceChildren();
        notice('Saved event checkpoint is invalid. Refreshing current state and replaying retained events.');
        scheduleRefresh();
        later(0);
        return;
      }
      if((error.status===409 || error.status===410) && error.detail?.earliest_cursor){
        evDiv.replaceChildren();
        notice('Event history changed or expired. Refreshing current state and replaying retained events.');
        scheduleRefresh();
        save(error.detail.earliest_cursor);
        later(0);
        return;
      }
      notice(error.status===404?'Durable event stream is disabled. Its checkpoint is saved until service resumes.':
        'Event stream unavailable. Retrying from the saved checkpoint.');
      later(3000);
    }
  }
  connect();
  return ()=>{stopped=true;clearTimeout(retry);close();};
}

// ── theme ─────────────────────────────────────────────────────────────
// auto follows prefers-color-scheme; the toggle cycles auto → light → dark and
// remembers the choice per browser (a viewer convenience, never bus state).
function applyTheme(t){
  document.documentElement.setAttribute('data-theme',t);
  const b=document.getElementById('theme-toggle');
  if(b)b.textContent=t==='light'?'☀ light':t==='dark'?'☾ dark':'◐ auto';
}
function toggleTheme(){
  const cur=document.documentElement.getAttribute('data-theme')||'auto';
  const next=cur==='auto'?'light':cur==='light'?'dark':'auto';
  try{localStorage.setItem('hive-theme',next);}catch(_){}
  applyTheme(next);
}
(function(){let t='auto';try{t=localStorage.getItem('hive-theme')||'auto';}catch(_){}applyTheme(t);})();

// ── keyboard ──────────────────────────────────────────────────────────
// Cards and rows are focusable (tabindex=0); Enter/Space activate them like a
// click, Escape closes the modal. Job chips on host cards open that job.
document.addEventListener('keydown',e=>{
  if(e.key==='Escape'){closeModalBtn();return;}
  if((e.key==='Enter'||e.key===' ')&&e.target&&e.target.matches&&e.target.matches('.row-clickable,.result-card,.failed-card')){e.preventDefault();e.target.click();}
});
document.getElementById('workers-grid').addEventListener('click',e=>{
  const b=e.target.closest&&e.target.closest('.wc-jobchip');
  if(!b)return;
  const j=_lastJobs[b.getAttribute('data-job')];
  if(j)showJobModal(j);
});

// ── tabs (operator 2026-11-12) ─────────────────────────────────────────
// "The control plane view and the lifecycle view on the dashboard probably should be consolidated and there
// are other views that might benefit from consolidation." Five tabs under the strip; every panel lives in
// exactly one. The address is #tab=<name> (plus &view=<sub-view> and &job=<id>), #job=<id>, or a panel id
// (#failed-panel, #fleet-panel ...), which opens the panel's tab and scrolls to it. The last tab, the
// control-plane view and the ledger state are per-browser conveniences in localStorage (never bus state).
const TABS=['attention','control','delivery','fleet','jobs'];
let _activeTab='attention';
function tabStore(k,v){
  try{if(v===undefined)return localStorage.getItem(k);localStorage.setItem(k,String(v));}catch(_){}
  return null;
}
// '#tab=jobs&view=done&job=01ab…' → {tab, view, job, anchor}; anything unknown is dropped, never thrown.
function parseDashHash(h){
  const out={tab:null,view:null,job:null,anchor:null};
  let s=String(h||'');if(s[0]==='#')s=s.slice(1);
  if(!s)return out;
  if(s.indexOf('=')<0){if(/^[A-Za-z][A-Za-z0-9_-]{0,60}$/.test(s))out.anchor=s;return out;}
  for(const part of s.split('&')){
    const i=part.indexOf('=');if(i<1)continue;
    const k=part.slice(0,i).toLowerCase();let v=part.slice(i+1);
    try{v=decodeURIComponent(v);}catch(_){continue;}
    if(k==='tab'&&TABS.indexOf(v)>=0)out.tab=v;
    else if(k==='view'&&/^[a-z_-]{1,20}$/.test(v))out.view=v;
    else if(k==='job'&&/^[0-9A-Za-z_-]{1,80}$/.test(v))out.job=v;
  }
  return out;
}
function storedTab(){const t=tabStore('hiveTab');return TABS.indexOf(t)>=0?t:'attention';}
function setHash(h){
  if(location.hash===h)return;
  try{history.replaceState(null,'',h);}catch(_){location.hash=h;}
}
function showTab(tab,opts){
  opts=opts||{};
  if(TABS.indexOf(tab)<0)tab='attention';
  const changed=tab!==_activeTab;
  _activeTab=tab;
  for(const t of TABS){
    const b=document.getElementById('tab-btn-'+t),p=document.getElementById('tab-'+t);
    const on=t===tab;
    if(b){b.setAttribute('aria-selected',on?'true':'false');b.tabIndex=on?0:-1;b.classList.toggle('on',on);}
    if(p)p.hidden=!on;
  }
  tabStore('hiveTab',tab);
  if(opts.hash!==false)setHash('#tab='+tab);
  const btn=document.getElementById('tab-btn-'+tab);
  if(opts.focus&&btn)btn.focus();
  if(btn&&btn.scrollIntoView&&opts.focus)btn.scrollIntoView({block:'nearest',inline:'nearest'});
  if(changed&&opts.refresh!==false){
    // render at once from the last snapshot, then fetch this tab's feeds
    if(_lastSnap&&!_refreshing)refreshAll(_lastSnap);
    // Opening a tab asks for that tab's feeds even when their own poll interval has
    // not elapsed yet: the reader opened the panel to see it now (operator 2026-11-28).
    feedForceTab(tab);
    scheduleRefresh(0);
    if(tab==='fleet')refreshApiUsage();
  }
}
function tabOfElement(el){
  const p=el&&el.closest?el.closest('.tab-panel'):null;
  return p?p.getAttribute('data-tab'):null;
}
// Open the tab (and control-plane view, and closed <details>) that holds element #id, then scroll to it.
function goToAnchor(id,opts){
  const el=document.getElementById(id);
  if(!el)return false;
  const tab=tabOfElement(el);
  if(tab)showTab(tab,opts);
  const sv=el.closest?el.closest('.subview'):null;
  if(sv&&sv.hidden&&sv.dataset&&sv.dataset.view)setCpView(sv.dataset.view);
  for(let d=el;d&&d!==document.body;d=d.parentElement){if(d.tagName==='DETAILS'&&!d.open)d.open=true;}
  const go=()=>{try{el.scrollIntoView({block:'start',behavior:'smooth'});}catch(_){el.scrollIntoView();}};
  if(typeof requestAnimationFrame==='function')requestAnimationFrame(go);else go();
  return true;
}
function applyHash(initial){
  const h=parseDashHash(location.hash);
  if(h.anchor)return goToAnchor(h.anchor,{refresh:!initial});
  if(!h.tab&&!h.job)return false;
  const tab=h.tab||(initial?storedTab():_activeTab);
  showTab(tab,{hash:!h.job,refresh:!initial});
  if(h.view){if(tab==='control')setCpView(h.view);else if(tab==='jobs')setLedgerState(h.view);}
  if(h.job)wiOpenJob(h.job);
  return true;
}
// One tablist: click selects; Left/Right/Home/End move and select (WAI-ARIA tabs, automatic activation).
function wireTablist(list,select){
  if(!list)return;
  const btns=()=>Array.from(list.querySelectorAll('[role="tab"]'));
  list.addEventListener('click',e=>{const b=e.target&&e.target.closest?e.target.closest('[role="tab"]'):null;if(b&&list.contains(b))select(b,false);});
  list.addEventListener('keydown',e=>{
    const all=btns(),i=all.indexOf(document.activeElement);if(i<0)return;
    let j=null;
    if(e.key==='ArrowRight')j=(i+1)%all.length;
    else if(e.key==='ArrowLeft')j=(i-1+all.length)%all.length;
    else if(e.key==='Home')j=0;
    else if(e.key==='End')j=all.length-1;
    if(j===null)return;
    e.preventDefault();select(all[j],true);
  });
}
// ── control plane views: Loops | Decisions & alerts | Lifecycle ──
const CP_VIEWS=['loops','decisions','lifecycle'];
let _cpView=(()=>{const v=tabStore('hiveCpView');return CP_VIEWS.indexOf(v)>=0?v:'loops';})();
function setCpView(view,focus){
  if(CP_VIEWS.indexOf(view)<0)view='loops';
  _cpView=view;tabStore('hiveCpView',view);
  for(const v of CP_VIEWS){
    const b=document.getElementById('cp-view-btn-'+v),p=document.getElementById('cp-view-'+v);
    const on=v===view;
    if(b){b.setAttribute('aria-selected',on?'true':'false');b.tabIndex=on?0:-1;b.classList.toggle('on',on);if(on&&focus)b.focus();}
    if(p)p.hidden=!on;
  }
  applyFilter('control');
}
// ── jobs ledger state: queued | running | done ──
const LEDGER_STATES=['queued','running','done'];
let _ledgerState=(()=>{const v=tabStore('hiveLedgerState');return LEDGER_STATES.indexOf(v)>=0?v:'queued';})();
function setLedgerState(state,focus){
  if(LEDGER_STATES.indexOf(state)<0)state='queued';
  _ledgerState=state;tabStore('hiveLedgerState',state);
  const panel=document.getElementById('ledger-panel');
  if(panel)panel.setAttribute('data-state',state);
  for(const v of LEDGER_STATES){
    const b=document.getElementById('ledger-btn-'+v);
    const on=v===state;
    // a toggle-button group, not tabs: queued and running are two filters of the same in-flight list
    if(b){b.setAttribute('aria-pressed',on?'true':'false');b.classList.toggle('on',on);if(on&&focus)b.focus();}
    const inflight=document.getElementById('ledger-inflight');
    if(inflight&&on&&v!=='done')inflight.setAttribute('aria-label','Work in flight: '+v);
  }
  renderLedgerCounts(_lastSnap);
  applyFilter('jobs');
}
// queued / running / done counts: work items when the bus serves them (and the ledger shows items), else jobs.
function ledgerCounts(snap){
  snap=snap||{};
  const items=ledgerMode()!=='raw';
  const act=items?wiFeed(snap,'workItemsActive'):null,done=items?wiFeed(snap,'workItems'):null;
  const out={queued:0,running:0,done:0,items:!!act};
  if(act){
    const open=act.items.filter(i=>i&&typeof i==='object'&&i.completed!==true&&i.outcome!=='aborted');
    out.running=open.filter(i=>wiRunState(i)==='running').length;out.queued=open.length-out.running;out.open=open.length;
  }else{
    out.queued=(snap.queued||[]).length+(snap.offered||[]).length;
    out.running=(snap.running||[]).length+(snap.claimed||[]).length;
  }
  if(done){const s=done.summary&&typeof done.summary==='object'?done.summary:null;
    out.done=s&&typeof s.completed==='number'?s.completed:done.items.filter(i=>i&&i.completed===true).length;}
  else out.done=(snap.doneRaw&&snap.doneRaw.total)||(snap.done||[]).length;
  return out;
}
function renderLedgerCounts(snap){
  if(!snap)return;
  const c=ledgerCounts(snap);
  for(const k of LEDGER_STATES){const e=document.getElementById('ledger-cnt-'+k);if(e)e.textContent=String(c[k]);}
  const empty=document.getElementById('ledger-empty');
  if(empty){
    const none=c.items&&c.open>0&&_ledgerState!=='done'&&!c[_ledgerState];
    empty.hidden=!none;
    empty.textContent=none?`No work items ${_ledgerState} (${c.open} in flight in the other state)`:'';
  }
}
// The Running table: claimed and running jobs (shown with the raw-jobs toggle, or on a bus without
// /v1/work-items; the work-item cards show them otherwise).
function refreshRunning(snap){
  const tbl=document.getElementById('running-tbl');
  if(!tbl)return;
  const items=!!wiFeed(snap,'workItemsActive')&&ledgerMode()!=='raw';
  if(tbl.style)tbl.style.display=items?'none':'';
  const all=[...(snap.running||[]),...(snap.claimed||[])].sort((a,b)=>(b.claimed_at||0)-(a.claimed_at||0));
  if(unchanged('running',all))return;
  const tb=tbl.querySelector('tbody');tb.innerHTML='';
  if(!all.length){const r=tb.insertRow();const c=td('<span class="dim">nothing running</span>');c.colSpan=4;r.appendChild(c);return;}
  for(const j of all){
    _lastJobs[j.id]=j;
    const r=tb.insertRow();
    r.className='row-clickable';r.tabIndex=0;
    r.onclick=()=>showJobModal(j);
    const host=String(j.claimed_by||'').split(':')[3]||'';
    r.appendChild(td(`<span class="kind ${kindClass(j.kind)}">${esc(j.kind)}</span><br><span class="s-${esc(j.status)} dim" style="font-size:.78em">${esc(j.status)}</span>`));
    r.appendChild(td(`${host?esc(host)+' · ':''}<span class="dim">${modelRuntimeLabel(j)}</span>`));
    r.appendChild(td(`<small class="dim">${esc((j.description||'').slice(0,55))}</small>`));
    r.appendChild(td(j.claim_lease_expires_at?esc(untilTime(j.claim_lease_expires_at)):'-'));
  }
}
// ── shared text filters: the control-plane views and the jobs ledger ──
const VIEW_FILTERS={
  control:['cp-filter','#cp-loops tbody tr, #cp-loop-tbl tbody tr, #cp-dec-tbl tbody tr, #lc-groups .lc-job'],
  jobs:['jobs-filter','#queue-items .wi-card, #jobs-tbl tbody tr, #running-tbl tbody tr, #results-list .wi-card, #results-list .result-card'],
};
function applyFilter(tab){
  const f=VIEW_FILTERS[tab];if(!f||typeof document.querySelectorAll!=='function')return;
  const inp=document.getElementById(f[0]);
  const q=String((inp&&inp.value)||'').trim().toLowerCase();
  for(const el of document.querySelectorAll(f[1])){
    const hit=!q||String(el.textContent||'').toLowerCase().indexOf(q)>=0;
    el.classList.toggle('filtered-out',!hit);
  }
  // a lifecycle phase with a matching job opens while a filter is set
  if(tab==='control'&&q)for(const d of document.querySelectorAll('#lc-groups details.lc-phase')){if(d.querySelector('.lc-job:not(.filtered-out)'))d.open=true;}
}
// ── remembered <details> (lanes, drill-downs, upstream groups) ──
const _kept=(()=>{try{const o=JSON.parse(localStorage.getItem('hiveOpen')||'{}');return o&&typeof o==='object'?o:{};}catch(_){return {};}})();
function keptSave(){
  const keys=Object.keys(_kept);
  for(const k of keys.slice(0,Math.max(0,keys.length-300)))delete _kept[k];
  try{localStorage.setItem('hiveOpen',JSON.stringify(_kept));}catch(_){}
}
function restoreKept(root){
  if(!root||!root.querySelectorAll)return;
  for(const d of root.querySelectorAll('details[data-keep]')){
    const k=d.getAttribute('data-keep');
    if(Object.prototype.hasOwnProperty.call(_kept,k)&&d.open!==!!_kept[k])d.open=!!_kept[k];
  }
}
if(typeof document!=='undefined'&&document.addEventListener)document.addEventListener('toggle',e=>{
  const t=e&&e.target;if(!t||!t.getAttribute)return;
  const k=t.getAttribute('data-keep');
  if(k){if(_kept[k]!==!!t.open){delete _kept[k];_kept[k]=!!t.open;keptSave();}return;}
  if(t.classList&&t.classList.contains('up-proj')&&t.dataset&&t.dataset.proj){
    _upOpen[t.dataset.proj]=!!t.open;try{localStorage.setItem('hiveUpOpen',JSON.stringify(_upOpen));}catch(_){}
  }
},true);
// ── control plane alerts: stale loops, unknown modes, loop errors in the last hour ──
function cpAlertList(snap,now){
  const m=cpLoopsModel(snap||{},now);
  const out=[];
  for(const l of m.loops){
    if(l.mode==='unknown')out.push({tone:'bad',text:`${l.loop}: mode unknown`});
    if(l.stale&&l.mode!=='off')out.push({tone:'warn',text:`${l.loop}: heartbeat ${l.hb_age===null?'never':lsDur(l.hb_age)+' ago'}`+(l.why?' · '+l.why:'')});
    if(l.errors_1h)out.push({tone:'bad',text:`${l.loop}: ${l.errors_1h} error${l.errors_1h===1?'':'s'} in the last hour`});
  }
  return {alerts:out,loops:m.loops.length};
}
function renderCpAlerts(snap){
  const box=document.getElementById('cp-alerts');if(!box)return;
  const a=cpAlertList(snap,Date.now()/1000);
  while(box.firstChild)box.removeChild(box.firstChild);
  // the alert count rides on the Decisions & alerts view tab (the decisions total is in the header notes)
  const cnt=document.getElementById('cpd-cnt');
  if(cnt){cnt.textContent=a.alerts.length?String(a.alerts.length):'';cnt.className='cnt'+(a.alerts.length?' tc-warn':'');}
  box.appendChild(lsEl('div','cpd-sub dim','alerts'));
  if(!a.alerts.length){box.appendChild(lsEl('div','dim cp-alert',a.loops?'no alerts: every loop is reporting':'no loops reporting'));return;}
  for(const x of a.alerts.slice(0,40))box.appendChild(lsEl('div','cp-alert dc-chip '+x.tone,x.text));
}
// ── tab badges: the one count each tab carries ──
function renderTabBadges(snap){
  const set=(t,txt,level)=>{const e=document.getElementById('tab-cnt-'+t);if(!e)return;e.textContent=txt?String(txt):'';e.className='tab-cnt'+(txt&&level&&level!=='ok'?' tc-'+level:'');};
  let m=null;try{m=stripModel(snap);}catch(_){m=null;}
  const lead=v=>{const x=/^(≥ )?\d+/.exec(String(v||''));return x&&x[0]!=='0'?x[0]:'';};
  if(m){
    set('attention',/stuck/.test(m.stuck.value)?lead(m.stuck.value):'',m.stuck.level);
    set('fleet',m.hosts.level==='crit'?lead(m.hosts.value):'',m.hosts.level);
    set('jobs',lead(m.queue.value),'');
  }
  const ov=ovFeed(snap);
  set('delivery',ov&&ovNum(ov,'ready_to_merge')?ovFmt(ov,ovNum(ov,'ready_to_merge'))+' ready':'','');
  const a=(snap&&(snap.cpLoops||snap.status))?cpAlertList(snap,Date.now()/1000).alerts.length:0;
  set('control',a||'',a?'warn':'');
}
const budgetDollars = new Intl.NumberFormat('en-US',{style:'currency',currency:'USD'});
function budgetMoney(micro){
  return typeof micro==='number'&&Number.isFinite(micro)?budgetDollars.format(micro/1000000):'unknown';
}
function budgetExpiry(epoch){
  if(typeof epoch!=='number'||!Number.isFinite(epoch))return null;
  const date=new Date(epoch*1000);
  return Number.isFinite(date.getTime())?date.toISOString().slice(0,10):null;
}
let lastBudgetWarning=null;
function renderWeeklyBudget(data,plans){
  const banner=document.getElementById('weekly-budget-banner');
  const totals=document.getElementById('weekly-budget-totals');
  const providers=document.getElementById('weekly-budget-providers');
  if(!banner||!totals||!providers)return;
  const state=(data||{}).state;
  if(data&&lastBudgetWarning&&Number.isFinite(data.week_start)&&data.week_start!==lastBudgetWarning.week_start)
    lastBudgetWarning=null;
  if(state==='red'||state==='amber')lastBudgetWarning=data;
  else if(state==='ok')lastBudgetWarning=null;
  const warning=lastBudgetWarning;
  if(warning){
    const stale=state!=='red'&&state!=='amber';
    const level=warning.state==='red'?'Weekly paid ceiling reached':'Weekly paid budget at 70% or higher';
    const text=level+' · '+budgetMoney(warning.counted_total_micro)+' of '+budgetMoney(warning.ceiling_micro)+
      (stale?' · Last confirmed totals. Current budget status unavailable.':' including open reservations.');
    if(banner.textContent!==text)banner.textContent=text;
    banner.className='budget-warning budget-'+warning.state;
    banner.hidden=false;
  }else{banner.hidden=true;banner.textContent='';}
  if(unchanged('weekly-budget',[data,plans]))return;
  providers.replaceChildren();
  if(!data){
    totals.textContent='Weekly budget data unavailable.';
    return;
  }
  const parked=Number.isInteger(data.parked_jobs)?String(data.parked_jobs):'unknown';
  totals.textContent='Counted '+budgetMoney(data.counted_total_micro)+' of '+budgetMoney(data.ceiling_micro)+
    ' · Week-to-date spend '+budgetMoney(data.spent_micro)+' (including '+budgetMoney(data.external_micro)+
    ' outside the bus) · Open reservations '+budgetMoney(data.held_micro)+
    ' · '+parked+' jobs awaiting budget reservation'+(state==='unknown'?' · Funding status unknown.':'');
  const names={'anthropic-credit':'Anthropic API credit','openai-api-credit':'OpenAI API credit',
    'mimo-direct':'MiMo direct','deepseek-direct':'DeepSeek direct'};
  const entries=Object.entries(data.providers||{}).filter(([,p])=>p&&typeof p==='object');
  for(const [counted,label] of [[true,'Counted providers'],[false,'Credits outside the weekly ceiling']]){
    const rows=entries.filter(([,p])=>p.counted===counted);
    if(!rows.length)continue;
    providers.appendChild(lsEl('h3','',label));
    const list=lsEl('ul','budget-providers');
    for(const [key,p] of rows){
      const li=lsEl('li',p.over_cap?'budget-over':'');
      li.appendChild(lsEl('strong','',names[key]||key));
      const expiry=budgetExpiry(p.expires_at);
      const terms=[budgetMoney(p.remaining_micro)+' remaining',p.over_cap?'over cap':String(p.state||'unknown')];
      if(expiry)terms.push('expires '+expiry+' UTC');
      if(typeof p.balance_micro==='number')terms.push('last reported balance '+budgetMoney(p.balance_micro));
      li.appendChild(lsEl('span','',terms.join(' · ')));
      list.appendChild(li);
    }
    providers.appendChild(list);
  }
  const planRows=Object.entries(plans||{}).filter(([,p])=>p&&typeof p==='object');
  if(planRows.length){
    providers.appendChild(lsEl('h3','','Subscriptions outside the weekly ceiling'));
    const list=lsEl('ul','budget-providers');
    for(const [provider,plan] of planRows){
      const li=lsEl('li','');
      li.appendChild(lsEl('strong','',provider));
      const fee=typeof plan.monthly_fee_usd==='number'?budgetDollars.format(plan.monthly_fee_usd)+' monthly':'monthly fee unknown';
      li.appendChild(lsEl('span','',fee+' · '+String(plan.state||'unknown')));
      list.appendChild(li);
    }
    providers.appendChild(list);
  }
}

// ── Fleet & spend summary row ──
function renderProviderSlots(data){
  const body=document.getElementById('provider-slots');
  if(!body)return;
  if(!data?.providers){
    body.innerHTML='<tr><td colspan="3">Provider slots unavailable</td></tr>';
    return;
  }
  body.innerHTML=Object.values(data.providers).map(row=>'<tr>'
    + '<td>'+esc(row.provider)+'</td><td>'+slotMeter(row)
    + '<span class="dim" title="learned concurrency cap"> learned '+esc(String(row.learned_cap??row.cap))
    +(row.cooling?' · cooling':'')+'</span></td>'
    + '<td>'+slotHolders(row)+'</td></tr>').join('');
}
// Held / cap with a thin fill bar, so a full pool reads at a glance.
function slotMeter(row){
  const cap=Number(row.cap)||0,held=Number(row.held)||0;
  const pct=cap>0?Math.min(100,Math.round(held*100/cap)):0;
  return '<span class="slot-count">'+esc(String(held))+' / '+esc(String(cap))+'</span>'
    + '<span class="slot-bar" aria-hidden="true"><span style="width:'+pct+'%"></span></span>';
}
// Holders: a few are listed one by one; a busy pool shows a per-host count and an expandable job list.
function slotHolders(row){
  const hs=Array.isArray(row.holders)?row.holders:[];
  if(!hs.length)return '—';
  const short=h=>esc(String(h.holder||'').slice(0,13));
  if(hs.length<=3)return hs.map(h=>'<span class="slot-chip">'+short(h)+' · '+esc(h.host||'?')+'</span>').join(' ');
  const byHost={};
  hs.forEach(h=>{const k=h.host||'?';byHost[k]=(byHost[k]||0)+1;});
  const chips=Object.entries(byHost).sort((a,b)=>b[1]-a[1]||a[0].localeCompare(b[0]))
    .map(([k,n])=>'<span class="slot-chip">'+esc(k)+' ×'+n+'</span>').join(' ');
  const list=hs.map(h=>'<li><code>'+short(h)+'</code> '+esc(h.kind||'')+' · '+esc(h.host||'?')+'</li>').join('');
  return chips+'<details class="slot-detail"><summary>'+hs.length+' jobs</summary><ul>'+list+'</ul></details>';
}
function renderFleetSummary(snap){
  const box=document.getElementById('fleet-summary');
  if(!box||!snap)return;
  const jobs=[...(snap.running||[]),...(snap.claimed||[])];
  const cutoff=Date.now()/1000-Number(snap.hideOfflineAfterS??21600);
  const agents=Array.isArray(snap.agents)?snap.agents.filter(a=>!['offline','stale'].includes(a.status)||Number(a.last_heartbeat||0)>=cutoff):snap.agents;
  const hosts=(snap.hosts||[]).filter(h=>!h.stale||Number(h.last_heartbeat||0)>=cutoff);
  const fm=buildFleetModel(agents,jobs,hosts,true);
  const L=fm.list;
  const live=L.filter(h=>h.sys&&!h.sys.stale).length,stale=L.filter(h=>h.sys&&h.sys.stale).length;
  const crit=L.filter(h=>h.health.level==='crit').length,warn=L.filter(h=>h.health.level==='warn').length;
  const tw=L.reduce((n,h)=>n+h.total,0),tb=L.reduce((n,h)=>n+h.busy,0),vt=L.reduce((n,h)=>n+h.vtotal,0),vb=L.reduce((n,h)=>n+h.vbusy,0);
  let gpu=0,npu=0;
  for(const h of (Array.isArray(snap.hosts)?snap.hosts:[])){
    if(!h||h.stale)continue;
    const rt=Array.isArray(h.gpus_runtime)?h.gpus_runtime:[];
    for(const g of rt){if(g&&g.kind==='npu')npu++;else if(g)gpu++;}
    if(h.has_npu&&!rt.some(g=>g&&g.kind==='npu'))npu++;
  }
  const chips=[];
  chips.push(['hosts',`${L.length}`,`${live} live · ${stale} stale${warn?` · ${warn} warn`:''}`,crit?'bad':(warn||stale?'warn':''),'fleet-panel',crit?`${crit} unhealthy`:'']);
  chips.push(['workers',`${tb}/${tw} busy`,vt?`verify ${vb}/${vt}`:(fm.degraded?'agents unavailable':''),tw?'':'bad','workers-grid','']);
  chips.push(['accelerators',`${gpu} GPU${gpu===1?'':'s'}`,npu?`${npu} NPU${npu===1?'':'s'}`:'reporting','','gpu-details','']);
  const mns=mnemosServersModel(snap,null,null);
  if(mns.visible)chips.push(['mnemos',mns.verdict,`${mns.servers.length} server${mns.servers.length===1?'':'s'}`,mns.verdict==='ok'||mns.verdict==='empty'?'':(mns.verdict==='degraded'?'warn':'bad'),'mns-panel','']);
  const u=_apiuLast;
  if(u&&Array.isArray(u.providers)){
    let tok=0;
    for(const p of u.providers){const w=p&&p.windows&&p.windows['24h'];if(!w)continue;if(p.location!=='local')tok+=(Number(w.tokens_in)||0)+(Number(w.tokens_out)||0);}
    const usd=apiuLedgerSpend(u.providers);
    const sh=Object.values(u.shippers||{}),fresh=sh.filter(t=>Date.now()/1000-t<300).length;
    chips.push(['API 24h',`${fmtTok(tok)} tok`,`$${usd.toFixed(2)} ledger · ${fresh}/${sh.length} shipping`,'','apiu-panel','']);
  }
  const ct=snap.costs&&snap.costs.totals;
  if(ct)chips.push(['jobs 24h',`$${(Number(ct.estimated_cost_usd)||0).toFixed(2)}`,`${Number(ct.job_count)||0} jobs priced`,'','cost-panel','']);
  while(box.firstChild)box.removeChild(box.firstChild);
  for(const [label,value,sub,tone,target,flag] of chips){
    const b=lsEl('button','fs-chip'+(tone?' fs-'+tone:''));
    b.type='button';b.setAttribute('data-target',target);
    if(label==='API 24h')b.title='Ledger spend total excludes flat subscription plan list-price equivalents.';
    b.setAttribute('aria-label',label+': '+value+(flag?' · '+flag:'')+(sub?' · '+sub:''));
    b.appendChild(lsEl('span','fs-label',label));
    b.appendChild(lsEl('span','fs-value',value));
    if(flag)b.appendChild(lsEl('span','fs-flag',flag));
    if(sub)b.appendChild(lsEl('span','fs-sub dim',sub));
    box.appendChild(b);
  }
}
// After the open tab rendered: the parts that read several panels at once.
function afterTabRender(tab){
  if(tab==='control'||tab==='*'){
    const wrap=document.getElementById('cpd-panel'),abs=document.getElementById('cpd-absent');
    if(abs)abs.hidden=!!(wrap&&wrap.style.display!=='none');
    renderCpAlerts(_lastSnap);
    applyFilter('control');
  }
  if(tab==='delivery'||tab==='*')restoreKept(document.getElementById('merge-lanes'));
  if(tab==='jobs'||tab==='*'){renderLedgerCounts(_lastSnap);applyFilter('jobs');}
}
function initTabs(){
  wireTablist(document.getElementById('tab-bar'),(b,key)=>showTab(b.getAttribute('data-tab'),{focus:key}));
  wireTablist(document.getElementById('cp-views'),(b,key)=>setCpView(b.getAttribute('data-view'),key));
  const ls=document.getElementById('ledger-states');
  if(ls)ls.addEventListener('click',e=>{const b=e.target&&e.target.closest?e.target.closest('button[data-view]'):null;if(b&&ls.contains(b))setLedgerState(b.getAttribute('data-view'));});
  setCpView(_cpView);
  setLedgerState(_ledgerState);
  // the strip's STUCK and HOSTS tiles open the Attention / Fleet & spend tab and scroll to the panel
  for(const a of document.querySelectorAll('#status-strip a[href^="#"]')){
    a.addEventListener('click',e=>{if(goToAnchor(a.getAttribute('href').slice(1)))e.preventDefault();});
  }
  const fs=document.getElementById('fleet-summary');
  if(fs)fs.addEventListener('click',e=>{const b=e.target&&e.target.closest?e.target.closest('.fs-chip'):null;if(b)goToAnchor(b.getAttribute('data-target'));});
  for(const [tab,[id]] of Object.entries(VIEW_FILTERS)){
    const inp=document.getElementById(id);
    if(inp)inp.addEventListener('input',()=>applyFilter(tab));
  }
  window.addEventListener('hashchange',()=>applyHash(false));
  // the static drill-downs remember open/closed per browser, like the lanes
  for(const [id,key] of [['gpu-details','fleet:gpu'],['hosts-details','fleet:hosts'],['cp-store-drill','cp:store'],
    ['sched-details','jobs:sched'],['events-details','jobs:events']]){const d=document.getElementById(id);if(d)d.setAttribute('data-keep',key);}
  restoreKept(document);
  if(!applyHash(true))showTab(storedTab(),{refresh:false});
}
// ── end tabs ───────────────────────────────────────────────────────────

// ── init ──────────────────────────────────────────────────────────────
// The board polls only while the tab is in front of the reader: a hidden tab
// (another window, a locked screen) costs nothing, and the board refreshes once
// when it comes back (operator 2026-11-28). document.hidden is the signal; the
// interval is stopped and started rather than skipped, so a hidden board never
// fetches at all.
function pageHidden(){
  return typeof document!=='undefined'&&document.hidden===true;
}
// The pausable timers: each one keeps its own period and is started and stopped
// with the page's visibility.
const _timers=[];
function pausedInterval(fn,ms){
  const h={fn,ms,timer:null};
  const start=()=>{if(h.timer||pageHidden())return;h.timer=setInterval(fn,ms);};
  const stop=()=>{if(h.timer){clearInterval(h.timer);h.timer=null;}};
  h.start=start;h.stop=stop;
  _timers.push(h);
  start();
  return h;
}
function pausePolling(){
  for(const t of _timers)t.stop();
}
function resumePolling(){
  for(const t of _timers)t.start();
}
// The page became visible again: ask for a fresh cycle once, so the board shows
// the current state rather than whatever was on screen when it went away.
function onVisibilityChange(){
  if(pageHidden()){pausePolling();return;}
  resumePolling();
  scheduleRefresh(0);
}
async function init(){
  try{await establishSession();}catch(e){
    document.getElementById('meta-time').textContent='authentication required: '+e.message;
    return;
  }
  initTabs();
  await registerAgent();
  await refreshAll();
  // SSE drives live refreshes; this is a slow safety net for a dropped stream.
  pausedInterval(refreshAll, 15000);
  refreshApiUsage();
  pausedInterval(refreshApiUsage, 30000);
  initSSE();
  if(typeof document!=='undefined'&&document.addEventListener)document.addEventListener('visibilitychange',onVisibilityChange);
}
init();
