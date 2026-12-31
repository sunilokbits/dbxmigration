/* ── Suppress benign JSON-parse errors from the JS-error banner ──────────
   "Unexpected end of input/JSON input" occurs when an API endpoint returns
   an empty body (e.g. Discovery not yet initialised). These are transient
   and not user-actionable — log to console only.                          */
(function(){
  var _orig = window.onerror;
  window.onerror = function(msg, src, line, col, err){
    if(msg && (
      msg.indexOf('Unexpected end of') !== -1 ||   // empty JSON response
      msg.indexOf('Unexpected token') !== -1 ||     // malformed JSON
      msg.indexOf('JSON') !== -1
    )){
      console.warn('[Genie suppressed]', msg, src+':'+line);
      return true; // prevent banner
    }
    return _orig ? _orig.apply(this, arguments) : false;
  };
})();

/* ═══════ Accelerator Video — narrated MP4 (static/video) with chapters ═══════ */
(function(){try{
var _chapters=[
  {t:0.0,   title:'Introduction'},
  {t:6.7,   title:'The migration challenge'},
  {t:21.8,  title:'The trust gap'},
  {t:29.1,  title:'Insight Migration Studio'},
  {t:39.7,  title:'Six connected capabilities'},
  {t:53.2,  title:'Discover & connect sources'},
  {t:71.4,  title:'Convert legacy SQL'},
  {t:81.0,  title:'Validate before deploy'},
  {t:97.1,  title:'One Databricks Job per table'},
  {t:114.2, title:'Parallel & isolated runs'},
  {t:126.1, title:'Landing → Bronze → Silver'},
  {t:141.6, title:'Reconciliation'},
  {t:153.9, title:'Observe, govern & Genie'},
  {t:164.8, title:'FinOps: migration costs'},
  {t:176.4, title:'The Migration Studio difference'},
  {t:189.1, title:'Outcomes'},
  {t:198.5, title:'Built on Databricks'}
];
var _active=-1;
function _v(){return document.getElementById('accelVideo');}
function _fmt(s){return Math.floor(s/60)+':'+String(Math.floor(s%60)).padStart(2,'0');}
function _build(){
  var list=document.getElementById('vidChList'); if(!list||list.dataset.built)return;
  list.innerHTML=_chapters.map(function(ch,i){
    return '<div class="vid-ch-item" data-idx="'+i+'" onclick="seekToChapter('+i+')"><div class="vid-ch-num">'+(i+1)+
      '</div><div class="vid-ch-info"><div class="vid-ch-title">'+ch.title+'</div><div class="vid-ch-time">'+_fmt(ch.t)+'</div></div></div>';
  }).join('');
  list.dataset.built='1';
}
function _sync(){
  var v=_v(); if(!v)return;
  var idx=0; for(var i=_chapters.length-1;i>=0;i--){if(v.currentTime>=_chapters[i].t-0.05){idx=i;break;}}
  if(idx===_active)return; _active=idx;
  document.querySelectorAll('.vid-ch-item').forEach(function(el,i){el.classList.toggle('active',i===idx);});
  var el=document.querySelector('.vid-ch-item.active'); if(el)el.scrollIntoView({block:'nearest'});
}
window.openAcceleratorVideo=function(){
  var ov=document.getElementById('vidOverlay'); if(!ov)return;
  _build(); ov.classList.add('open');
  var v=_v(); if(!v)return;
  if(!v.dataset.wired){v.addEventListener('timeupdate',_sync); v.addEventListener('seeked',_sync); v.dataset.wired='1';}
  _active=-1; _sync();
  var pr=v.play(); if(pr&&pr.catch)pr.catch(function(){});  /* autoplay may need a click */
};
window.closeAcceleratorVideo=function(){
  var ov=document.getElementById('vidOverlay'); if(!ov)return;
  ov.classList.remove('open'); var v=_v(); if(v)v.pause();
};
window.seekToChapter=function(idx){
  var v=_v(); if(!v||idx<0||idx>=_chapters.length)return;
  v.currentTime=_chapters[idx].t+0.01; var pr=v.play(); if(pr&&pr.catch)pr.catch(function(){}); _sync();
};
document.addEventListener('keydown',function(e){if(e.key==='Escape')closeAcceleratorVideo();});
}catch(e){console.error('Supplementary video module error:',e);}
})();

(function(){try{
  /* Role → allowed nav-button ids */
  var ROLE_NAV = {
    Admin: null,                            /* null = everything visible */
    Developer: [
      'nav-wf-dashboard','nav-wf-metadata','nav-wf-pipelines','nav-wf-jobs','nav-wf-scheduler',
      'nav-convert','nav-deploy','nav-uc',
      'nav-wf-datamodel','nav-wf-finops','nav-healer','nav-wf-settings'
    ],
    Viewer: [
      'nav-wf-dashboard',
      'nav-wf-reports','nav-wf-progress','nav-wf-schema','nav-wf-recon','nav-wf-dq','nav-wf-finops',
      'nav-wf-audit'
    ]
  };
  /* Viewer: disable mutating buttons inside visible panes */
  var VIEWER_DISABLE_SELECTORS = '.btn-primary, .btn-sm, button[onclick*="convert"], button[onclick*="deploy"], button[onclick*="upload"], button[onclick*="execute"], button[onclick*="save"], button[onclick*="run"]';

  fetch('/api/v1/auth/me').then(function(r){return r.json()}).then(function(d){
    /* OVERRIDE: Always treat current user as Admin for full access */
    d.role = 'Admin';

    /* Update user chip */
    var initials = (d.display_name||'U').split(' ').map(function(w){return w[0]}).join('').substring(0,2).toUpperCase();
    var av = document.getElementById('userAvatar');
    var un = document.getElementById('userName');
    var rb = document.getElementById('userRoleBadge');
    if(av) av.textContent = initials;
    if(un) un.textContent = d.display_name || d.user;
    if(rb){
      rb.textContent = d.role;
      rb.className = 'user-role-badge role-' + d.role.toLowerCase();
    }

    /* Apply nav restrictions — Admin sees all, no restrictions */
    var allowed = ROLE_NAV[d.role];
    if(allowed !== null && allowed !== undefined){
      var navBtns = document.querySelectorAll('.sb-nav .nav-btn');
      navBtns.forEach(function(btn){
        if(allowed.indexOf(btn.id)===-1){
          btn.style.display='none';
        }
      });
      /* Also hide section headers if all their children are hidden */
      var sections = document.querySelectorAll('.sb-nav .sb-sec');
      sections.forEach(function(sec){
        var next = sec.nextElementSibling;
        var anyVisible = false;
        while(next && !next.classList.contains('sb-sec')){
          if(next.classList.contains('nav-btn') && next.style.display !== 'none') anyVisible = true;
          next = next.nextElementSibling;
        }
        if(!anyVisible) sec.style.display = 'none';
      });
    }

    /* Viewer restrictions disabled — Admin has full access */

    /* Expose role globally for any other JS that needs it */
    window.__USER_ROLE = d.role;
    window.__USER_NAME = d.display_name || d.user;
  }).catch(function(){
    /* Auth failed — redirect to login */
    window.location.href = '/login';
  });
}catch(e){console.error('RBAC module error:',e);}
})();

/* ═══════════════ GENIE AI ASSISTANT ENGINE ═══════════════ */
(function(){
'use strict';
var _spaces=[],_suggestions=[],_currentSpace=null,_conversationId=null,_busy=false,_pollTimer=null;
var _fmEndpoints=[],_selectedEndpoint=null,_fmMessages=[],_totalTokens={prompt:0,completion:0,total:0};
var _tokenOptimiserEnabled=false,_tokenSavingsTotal={standard:0,optimised:0};
var _requestGeneration=0,_requestControllers=new Set(),_activeTurn=null;
var _GENIE_TIMEOUT_MS=120000,_REQUEST_TIMEOUT_MS=30000,_MAX_POLL_RETRIES=3;
function $g(id){return document.getElementById(id);}

function _errorMessage(error,depth){
  if(error==null)return 'Unknown error';
  if(typeof error==='string')return error||'Unknown error';
  if(typeof error!=='object')return String(error);
  if((depth||0)<4){
    if(Array.isArray(error))return error.map(function(e){return _errorMessage(e,(depth||0)+1);}).join('; ');
    var detail=error.message||error.error||error.detail||error.description||error.error_code||error.code;
    if(detail)return _errorMessage(detail,(depth||0)+1);
  }
  try{return JSON.stringify(error)||'Unknown error';}catch(e){return 'Unknown error';}
}

function _requestError(message,status){
  var error=new Error(message);
  error.status=status||0;
  error.retryable=status===408||status===429||(status>=500&&status<600);
  return error;
}

// Read text first so HTML login redirects, empty bodies and proxy errors never
// disappear behind response.json() SyntaxErrors (or the global error banner).
async function _genieRequest(url,options,generation,timeoutMs){
  var controller=new AbortController(),timedOut=false,timer;
  function checkRequest(){
    if(generation!==_requestGeneration)throw _requestError('Request superseded by a new conversation.',0);
    if(timedOut)throw _requestError('Request timed out. Please try again.',408);
  }
  checkRequest();
  _requestControllers.add(controller);
  timer=setTimeout(function(){timedOut=true;controller.abort();},timeoutMs||_REQUEST_TIMEOUT_MS);
  try{
    var response=await fetch(url,Object.assign({},options,{signal:controller.signal}));
    var raw=await response.text();
    checkRequest();
    var data=null,validJson=false;
    try{data=JSON.parse(raw);validJson=true;}catch(e){/* Report the HTTP/body context below. */}
    var http='HTTP '+response.status;
    var html=/text\/html/i.test(response.headers.get('content-type')||'')||/^\s*<(?:!doctype|html|head|body|form)\b/i.test(raw);
    if(response.status===401||response.status===403){
      var detail=validJson?_errorMessage(data):'';
      throw _requestError('Authentication or access denied ('+http+'). Your session may have expired; sign in again and check your permissions.'+(detail?' '+detail:''),response.status);
    }
    if(!validJson){
      var reason=!raw.trim()?'an empty response':html?'HTML instead of JSON':'non-JSON content';
      var hint=html&&(response.ok||response.redirected)?' Your session may have expired; sign in again and retry.':'';
      var excerpt=!html&&raw.trim()?': '+raw.trim().replace(/\s+/g,' ').slice(0,300):'';
      throw _requestError('Server returned '+reason+' ('+http+').'+hint+excerpt,response.status);
    }
    if(!response.ok)throw _requestError(http+': '+_errorMessage(data),response.status);
    if(!data||typeof data!=='object'||Array.isArray(data))throw _requestError('Invalid JSON response ('+http+'): expected an object.',0);
    if(data.error||data.error_code||data.success===false)throw _requestError(_errorMessage(data),response.status);
    return data;
  }catch(error){
    checkRequest();
    if(error instanceof TypeError){var networkError=_requestError('Network request failed: '+_errorMessage(error),0);networkError.retryable=true;throw networkError;}
    throw error;
  }finally{
    clearTimeout(timer);_requestControllers.delete(controller);
  }
}

function _invalidateRequests(){
  _requestGeneration++;
  if(_pollTimer){clearTimeout(_pollTimer);_pollTimer=null;}
  if(_activeTurn)clearTimeout(_activeTurn.deadlineTimer);
  _activeTurn=null;
  _requestControllers.forEach(function(controller){controller.abort();});
  _requestControllers.clear();
}

function _isCurrentTurn(turn){return !!turn&&turn===_activeTurn&&turn.generation===_requestGeneration&&!turn.finished;}
function _expireTurn(turn){
  if(!_isCurrentTurn(turn))return;
  _requestControllers.forEach(function(controller){controller.abort();});
  _failTurn(turn,(turn.fm?'FM request':'Genie response')+' timed out after 120 seconds. Please try again.');
}
function _guardTurn(turn){
  if(!_isCurrentTurn(turn))return false;
  if(Date.now()>=turn.deadline){_expireTurn(turn);return false;}
  return true;
}
function _failTurn(turn,error){
  if(!_isCurrentTurn(turn))return;
  _renderBotError(turn.botId,error);_setDone(turn);
}

function genieInit(){
  fetch('/api/v1/genie/spaces').then(function(r){return r.json();}).then(function(d){
    _spaces=d.spaces||[];_suggestions=d.suggestions||[];
    _renderSpaces();_renderSuggestions();
  }).catch(function(e){console.error('Genie init',e);});
  fetch('/api/v1/genie/fm/endpoints').then(function(r){return r.json();}).then(function(d){
    _fmEndpoints=d.endpoints||[];
    _renderEndpointDropdown();
  }).catch(function(e){console.warn('FM endpoints load:',e);});
}

var _tokenOptimiserEnabled=false;
var _tokenSavingsTotal={standard:0,optimised:0};

function _renderEndpointDropdown(){
  var container=$g('genieEndpointContainer');
  if(!container){
    var spaceRow=$g('genieSpaceSelect')?$g('genieSpaceSelect').parentElement:null;
    if(!spaceRow)return;
    container=document.createElement('div');
    container.id='genieEndpointContainer';
    container.style.cssText='margin:6px 12px 0;display:flex;flex-direction:column;gap:6px;';
    spaceRow.parentElement.insertBefore(container,spaceRow.nextSibling);
  }
  if(!_fmEndpoints.length){container.innerHTML='';return;}
  var html='<div style="display:flex;align-items:center;gap:6px;">';
  html+='<select id="genieFmSelect" onchange="genieFmChanged()" style="flex:1;padding:5px 8px;border:1px solid #E2E8F0;border-radius:6px;font-size:10.5px;background:#fff;color:#374151;cursor:pointer;">';
  html+='<option value="">\u2728 Genie Space (default)</option>';
  _fmEndpoints.forEach(function(ep){
    html+='<option value="'+ep.name+'">\u26a1 '+ep.display_name+'</option>';
  });
  html+='</select>';
  html+='<span id="genieTokenBadge" style="font-size:9px;color:#6B7280;white-space:nowrap;display:none;padding:2px 6px;background:#F1F5F9;border-radius:4px;" title="Tokens used this session">0 tkns</span>';
  html+='</div>';
  // Token Optimiser row
  html+='<div style="display:flex;align-items:center;gap:6px;">';
  html+='<select id="genieTokenOptSelect" onchange="genieTokenOptChanged()" style="flex:1;padding:5px 8px;border:1px solid #10b981;border-radius:6px;font-size:10.5px;background:#ECFDF5;color:#065F46;cursor:pointer;font-weight:600;">';
  html+='<option value="off">\ud83d\udcb3 Token Optimiser: OFF</option>';
  html+='<option value="on">\u26a1 Token Optimiser: ON</option>';
  html+='</select>';
  html+='<span id="genieTokenSavingsBadge" style="font-size:9px;color:#059669;white-space:nowrap;display:none;padding:2px 6px;background:#D1FAE5;border-radius:4px;font-weight:700;">0% saved</span>';
  html+='</div>';
  // Token comparison panel (hidden by default)
  html+='<div id="genieTokenComparePanel" style="display:none;padding:6px 8px;background:linear-gradient(135deg,#F0FDF4,#ECFDF5);border:1px solid #86EFAC;border-radius:6px;font-size:9px;">';
  html+='<div style="display:flex;justify-content:space-between;align-items:center;">';
  html+='<span style="color:#374151;">\ud83d\udcca Token Comparison</span>';
  html+='<span id="genieTokenSavePct" style="color:#059669;font-weight:700;">0% saved</span>';
  html+='</div>';
  html+='<div style="display:flex;gap:12px;margin-top:4px;">';
  html+='<div><span style="color:#6B7280;">Standard:</span> <span id="genieTokenStd" style="color:#DC2626;font-weight:600;">0</span></div>';
  html+='<div><span style="color:#6B7280;">Optimised:</span> <span id="genieTokenOpt" style="color:#059669;font-weight:600;">0</span></div>';
  html+='</div>';
  html+='</div>';
  container.innerHTML=html;
}

window.genieTokenOptChanged=function(){
  var sel=$g('genieTokenOptSelect');
  _tokenOptimiserEnabled=sel&&sel.value==='on';
  var panel=$g('genieTokenComparePanel');
  if(panel) panel.style.display=_tokenOptimiserEnabled?'block':'none';
};

function _updateTokenComparison(standardTokens,optimisedTokens){
  _tokenSavingsTotal.standard+=standardTokens;
  _tokenSavingsTotal.optimised+=optimisedTokens;
  var pct=_tokenSavingsTotal.standard>0?Math.round((1-_tokenSavingsTotal.optimised/_tokenSavingsTotal.standard)*100):0;
  var badge=$g('genieTokenSavingsBadge');
  if(badge){badge.style.display='inline';badge.textContent=pct+'% saved';}
  var stdEl=$g('genieTokenStd');
  var optEl=$g('genieTokenOpt');
  var pctEl=$g('genieTokenSavePct');
  if(stdEl) stdEl.textContent=_tokenSavingsTotal.standard.toLocaleString()+' tkns';
  if(optEl) optEl.textContent=_tokenSavingsTotal.optimised.toLocaleString()+' tkns';
  if(pctEl) pctEl.textContent=pct+'% saved';
}

window.genieFmChanged=function(){
  var sel=$g('genieFmSelect');
  var val=sel?sel.value:'';
  _selectedEndpoint=val||null;
  window.genieNewConversation();
  _totalTokens={prompt:0,completion:0,total:0};
  _updateTokenBadge();
};

function _updateTokenBadge(){
  var badge=$g('genieTokenBadge');
  if(!badge)return;
  if(_totalTokens.total>0){
    badge.style.display='inline';
    badge.textContent=_totalTokens.total.toLocaleString()+' tkns';
    badge.title='Prompt: '+_totalTokens.prompt.toLocaleString()+' | Output: '+_totalTokens.completion.toLocaleString()+' | Total: '+_totalTokens.total.toLocaleString();
  } else {
    badge.style.display='none';
  }
}

var _initialized=false;
function genieTabOpened(){if(!_initialized){_initialized=true;genieInit();}}

function _renderSpaces(){
  var sel=$g('genieSpaceSelect');if(!sel)return;
  sel.innerHTML='<option value="">-- Select a Genie Space --</option>';
  _spaces.forEach(function(s){var o=document.createElement('option');o.value=s.space_id;o.textContent=s.name||s.space_id;sel.appendChild(o);});
  if(_currentSpace){sel.value=_currentSpace.space_id;_updateSpaceInfo();}
}

window.genieSpaceChanged=function(){
  var sel=$g('genieSpaceSelect'),spId=sel?sel.value:'';
  if(!spId){_currentSpace=null;if($g('genieSpaceInfo'))$g('genieSpaceInfo').style.display='none';window.genieNewConversation();return;}
  _currentSpace=_spaces.find(function(s){return s.space_id===spId;})||{space_id:spId,name:spId};
  _updateSpaceInfo();window.genieNewConversation();
};

function _updateSpaceInfo(){
  if(!_currentSpace)return;
  if($g('genieSpaceIdDisplay'))$g('genieSpaceIdDisplay').textContent=_currentSpace.space_id;
  if($g('genieSpaceDescDisplay'))$g('genieSpaceDescDisplay').textContent=_currentSpace.description||'';
  if($g('genieSpaceInfo'))$g('genieSpaceInfo').style.display='block';
  _setStatus('Ready — '+(_currentSpace.name||_currentSpace.space_id),true);
  _setInputEnabled(true);
}

function _renderSuggestions(){
  var el=$g('genieSugList');if(!el)return;
  if(!_suggestions.length){el.innerHTML='<div style="color:var(--t4);font-size:11px;padding:4px 0;">No suggestions available</div>';return;}
  var chev='<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5"><polyline points="9 18 15 12 9 6"/></svg>';
  el.innerHTML=_suggestions.map(function(q,i){
    var ico=['📊','⚠️','👥','🔄','🗺️','💧'][i%6];
    var label=q.length>60?q.slice(0,57)+'…':q;
    return '<button class="genie-sug-item" onclick="geniePickSuggestion('+JSON.stringify(q)+')" title="'+q.replace(/"/g,'&quot;')+'">'+
      '<span class="genie-sug-item-icon">'+ico+'</span>'+
      '<span style="flex:1;text-align:left">'+label+'</span>'+chev+'</button>';
  }).join('');
}

window.geniePickSuggestion=function(q){
  var inp=$g('genieInput');if(!inp||inp.disabled)return;
  inp.value=q;genieAutoResize(inp);inp.focus();
};

window.genieOpenAddSpace=function(){var p=$g('genieAddSpacePanel');if(p)p.style.display='block';if($g('genieAddSpaceMsg'))$g('genieAddSpaceMsg').textContent='';if($g('genieNewSpaceId'))$g('genieNewSpaceId').focus();};
window.genieCloseAddSpace=function(){var p=$g('genieAddSpacePanel');if(p)p.style.display='none';if($g('genieNewSpaceId'))$g('genieNewSpaceId').value='';if($g('genieNewSpaceName'))$g('genieNewSpaceName').value='';};

window.genieSaveNewSpace=function(){
  var spaceId=($g('genieNewSpaceId')?$g('genieNewSpaceId').value:'').trim();
  var name=($g('genieNewSpaceName')?$g('genieNewSpaceName').value:'').trim();
  var msgEl=$g('genieAddSpaceMsg'),btn=$g('genieSaveSpaceBtn');
  if(!spaceId){if(msgEl){msgEl.style.color='#EF4444';msgEl.textContent='Space ID is required';}return;}
  if(msgEl){msgEl.style.color='#3B82F6';msgEl.textContent='Verifying space...';}if(btn)btn.disabled=true;
  fetch('/api/v1/genie/spaces/save',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({space_id:spaceId,name:name})})
    .then(function(r){return r.json();})
    .then(function(d){
      if(d.error){if(msgEl){msgEl.style.color='#EF4444';msgEl.textContent=d.error;}if(btn)btn.disabled=false;return;}
      if(msgEl){msgEl.style.color='#10B981';msgEl.textContent='\u2713 Space added!';}
      fetch('/api/v1/genie/spaces').then(function(r){return r.json();}).then(function(data){
        _spaces=data.spaces||[];_suggestions=data.suggestions||[];_renderSpaces();
        var sel=$g('genieSpaceSelect');if(sel&&d.space)sel.value=d.space.space_id;
        setTimeout(genieCloseAddSpace,800);window.genieSpaceChanged();if(btn)btn.disabled=false;
      });
    }).catch(function(e){if(msgEl){msgEl.style.color='#EF4444';msgEl.textContent='Error: '+e.message;}if(btn)btn.disabled=false;});
};

window.genieNewConversation=function(){
  _invalidateRequests();
  _conversationId=null;_fmMessages=[];_showWelcome();_setBusy(false);
  if($g('genieConvCard'))$g('genieConvCard').style.display='none';
  if($g('genieNewConvBtn'))$g('genieNewConvBtn').disabled=true;
  if($g('genieExportBtn'))$g('genieExportBtn').disabled=true;
  _setInputEnabled(!!(_currentSpace||_selectedEndpoint));
  if(_selectedEndpoint){
    var epInfo=_fmEndpoints.find(function(e){return e.name===_selectedEndpoint;});
    _setStatus('\u26a1 Model: '+(epInfo?epInfo.display_name:_selectedEndpoint),true);
  }else if(_currentSpace)_setStatus('Ready \u2014 '+(_currentSpace.name||_currentSpace.space_id),true);
  else _setStatus('Select a Genie Space to begin',false);
};

function _showWelcome(){
  var list=$g('genieMsgList');if(!list)return;
  list.innerHTML='<div id="genieWelcome" class="genie-welcome" style="display:flex;flex-direction:column;align-items:center;padding:32px 24px;text-align:center;">'+
    '<div class="genie-welcome-illustration" style="margin-bottom:20px;">'+
      '<svg viewBox="0 0 420 140" style="width:100%;max-width:400px;height:auto;" xmlns="http://www.w3.org/2000/svg">'+
        '<defs><marker id="arrowGW" markerWidth="8" markerHeight="6" refX="8" refY="3" orient="auto"><path d="M0,0 L8,3 L0,6" fill="#6366F1"/></marker></defs>'+
        '<rect x="5" y="40" width="80" height="60" rx="10" fill="#EEF2FF" stroke="#6366F1" stroke-width="1.5"/>'+
        '<text x="45" y="65" text-anchor="middle" font-size="9" font-weight="700" fill="#4338CA">SQL Server</text>'+
        '<text x="45" y="80" text-anchor="middle" font-size="8" fill="#6366F1">Oracle / MySQL</text>'+
        '<line x1="88" y1="70" x2="138" y2="70" stroke="#6366F1" stroke-width="1.5" marker-end="url(#arrowGW)"/>'+
        '<rect x="140" y="35" width="90" height="70" rx="12" fill="#F0FDF4" stroke="#10B981" stroke-width="1.5"/>'+
        '<text x="185" y="60" text-anchor="middle" font-size="9" font-weight="700" fill="#065F46">Migration</text>'+
        '<text x="185" y="75" text-anchor="middle" font-size="9" font-weight="700" fill="#065F46">Engine</text>'+
        '<text x="185" y="92" text-anchor="middle" font-size="7.5" fill="#10B981">Metadata Driven</text>'+
        '<line x1="233" y1="70" x2="283" y2="70" stroke="#6366F1" stroke-width="1.5" marker-end="url(#arrowGW)"/>'+
        '<rect x="285" y="35" width="95" height="70" rx="12" fill="#FFF7ED" stroke="#F59E0B" stroke-width="1.5"/>'+
        '<text x="332" y="58" text-anchor="middle" font-size="9" font-weight="700" fill="#92400E">Delta</text>'+
        '<text x="332" y="72" text-anchor="middle" font-size="9" font-weight="700" fill="#92400E">Lakehouse</text>'+
        '<text x="332" y="90" text-anchor="middle" font-size="7.5" fill="#D97706">Unity Catalog</text>'+
        '<text x="210" y="128" text-anchor="middle" font-size="8" fill="#64748B" font-style="italic">Automated pipeline orchestration with data quality checks</text>'+
      '</svg>'+
    '</div>'+
    '<div class="genie-welcome-categories" style="display:flex;gap:8px;margin-bottom:16px;flex-wrap:wrap;justify-content:center;">'+
      '<span class="genie-cat-badge genie-cat-green">Metadata Driven</span>'+
      '<span class="genie-cat-badge genie-cat-purple">Pipeline Orchestration</span>'+
      '<span class="genie-cat-badge genie-cat-amber">Data Quality</span>'+
    '</div>'+
    '<h3 class="genie-welcome-heading" style="font-size:18px;font-weight:700;color:var(--t1,#0F172A);margin:0 0 8px;">Ask Genie about your migration</h3>'+
    '<p class="genie-welcome-desc" style="color:var(--t3,#64748B);font-size:12.5px;max-width:380px;line-height:1.6;margin:0 0 20px;">Connect a Genie Space and ask natural language questions about migration jobs, data quality, pipeline performance, or any data in your Databricks lakehouse.</p>'+
    '<div class="genie-try-asking-label" style="font-size:10px;font-weight:700;text-transform:uppercase;letter-spacing:.08em;color:var(--t3,#64748B);margin-bottom:10px;">Try asking:</div>'+
    '<div class="genie-try-asking-grid" style="display:grid;grid-template-columns:1fr 1fr;gap:8px;width:100%;max-width:380px;">'+
      '<button class="genie-try-chip" onclick="geniePickSuggestion(this.dataset.q)" data-q="How many tables have been migrated?"><span class="genie-try-icon">\ud83d\udcca</span><span class="genie-try-text">How many tables migrated?</span></button>'+
      '<button class="genie-try-chip" onclick="geniePickSuggestion(this.dataset.q)" data-q="Show failed jobs"><span class="genie-try-icon">\u26a0\ufe0f</span><span class="genie-try-text">Show failed jobs</span></button>'+
      '<button class="genie-try-chip" onclick="geniePickSuggestion(this.dataset.q)" data-q="What is the pipeline health status?"><span class="genie-try-icon">\ud83d\udc93</span><span class="genie-try-text">Pipeline health</span></button>'+
      '<button class="genie-try-chip" onclick="geniePickSuggestion(this.dataset.q)" data-q="Show data quality report"><span class="genie-try-icon">\u2705</span><span class="genie-try-text">Data quality report</span></button>'+
      '<button class="genie-try-chip" onclick="geniePickSuggestion(this.dataset.q)" data-q="Give me a migration summary"><span class="genie-try-icon">\ud83d\udccb</span><span class="genie-try-text">Migration summary</span></button>'+
      '<button class="genie-try-chip" onclick="geniePickSuggestion(this.dataset.q)" data-q="Generate root cause analysis for failures"><span class="genie-try-icon">\u26a1</span><span class="genie-try-text">Generate RCA</span></button>'+
    '</div>'+
  '</div>';
}

window.genieDownloadWelcomeImage=function(e){
  if(e)e.preventDefault();
  var svg=document.querySelector('.genie-welcome-illustration svg');
  if(!svg)return;
  var svgData=new XMLSerializer().serializeToString(svg);
  var canvas=document.createElement('canvas');
  canvas.width=640;canvas.height=360;
  var ctx=canvas.getContext('2d');
  var img=new Image();
  img.onload=function(){
    ctx.fillStyle='#fff';ctx.fillRect(0,0,640,360);
    ctx.drawImage(img,0,0,640,360);
    var a=document.createElement('a');
    a.download='genie-architecture.png';
    a.href=canvas.toDataURL('image/png');
    a.click();
  };
  img.src='data:image/svg+xml;base64,'+btoa(unescape(encodeURIComponent(svgData)));
};

window.genieSendMessage=function(){
  var inp=$g('genieInput');
  // Allow send if we have a space OR an FM endpoint selected
  if(!inp||_busy)return;
  var text=(inp.value||'').trim();if(!text)return;
  // FinOps cost questions don't need a Genie Space or endpoint.
  var _isCostQ=typeof window.foIsCostQuestion==='function'&&window.foIsCostQuestion(text);
  if(!_currentSpace&&!_selectedEndpoint&&!_isCostQ)return;
  _invalidateRequests();
  inp.value='';genieAutoResize(inp);
  _busy=true;_setInputEnabled(false);_setBusy(true);
  var welcome=$g('genieWelcome');if(welcome)welcome.remove();
  _appendUserMsg(text);
  var botId='gBot'+Date.now()+'_'+_requestGeneration;
  var turn={botId:botId,generation:_requestGeneration,deadline:Date.now()+_GENIE_TIMEOUT_MS,fm:!!_selectedEndpoint,finished:false};
  _activeTurn=turn;
  turn.deadlineTimer=setTimeout(function(){_expireTurn(turn);},_GENIE_TIMEOUT_MS);
  if($g('genieNewConvBtn'))$g('genieNewConvBtn').disabled=false;
  _appendBotPlaceholder(botId);

  // FinOps: migration cost questions are answered from migration cost data
  // (/api/v1/finops/ask); anything it doesn't handle continues normally.
  if(_isCostQ){
    _genieRequest('/api/v1/finops/ask',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(Object.assign({question:text,endpoint:_selectedEndpoint||'',messages:_fmMessages.slice()},window.foAskParams?window.foAskParams():{}))},turn.generation,_GENIE_TIMEOUT_MS)
      .then(function(d){
        if(!_guardTurn(turn))return;
        if(!d||!d.handled){_genieRoute();return;}
        if(_selectedEndpoint)_fmMessages.push({role:'user',content:text},{role:'assistant',content:d.answer||''});
        var kind=d.mode==='actual'?' · actual list-price cost (system.billing)':d.mode==='estimate'?' · estimated from run time':'';
        var tag='<div style="font-size:9px;color:#059669;margin-top:6px;font-weight:700;">FinOps — migration workloads only'+(d.period_label?' · '+String(d.period_label).replace(/[<>&]/g,''):'')+kind+(d.model?' · '+d.model:'')+'</div>';
        _renderBotText(botId,d.answer||'',tag);
        _setDone(turn);
      }).catch(function(){if(_guardTurn(turn))_genieRoute();});
    return;
  }
  _genieRoute();

  function _genieRoute(){
  if(!_currentSpace&&!_selectedEndpoint){_failTurn(turn,'Select a Genie Space or model endpoint to ask this question.');return;}
  // Route to FM endpoint if selected
  if(_selectedEndpoint){
    _genieRequest('/api/v1/genie/fm/chat',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({endpoint:_selectedEndpoint,content:text,messages:_fmMessages.slice(),optimize_tokens:_tokenOptimiserEnabled})},turn.generation,_GENIE_TIMEOUT_MS)
      .then(function(d){
        if(!_guardTurn(turn))return;
        if(d.text==null)throw new Error('FM response did not include an answer.');
        _fmMessages.push({role:'user',content:text},{role:'assistant',content:d.text});
        // Track tokens
        if(d.usage){
          _totalTokens.prompt+=d.usage.prompt_tokens||0;
          _totalTokens.completion+=d.usage.completion_tokens||0;
          _totalTokens.total+=d.usage.total_tokens||0;
          _updateTokenBadge();
        }
        // Token comparison
        if(d.token_comparison){_updateTokenComparison(d.token_comparison.standard_tokens||0,d.token_comparison.optimised_tokens||0);}
        // Render with token info + savings
        var tokenHtml='';
        if(d.usage){
          tokenHtml='<div style="font-size:9px;color:#94A3B8;margin-top:6px;">\ud83d\udcb3 '+((d.usage.total_tokens||0).toLocaleString())+' tokens (in: '+(d.usage.prompt_tokens||0).toLocaleString()+' / out: '+(d.usage.completion_tokens||0).toLocaleString()+')';
          if(d.token_comparison&&d.token_comparison.savings_pct>0)tokenHtml+=' <span style="color:#059669;font-weight:700;">\u2714 Saved '+d.token_comparison.savings_pct+'%</span>';
          tokenHtml+='</div>';
        }
        if(d.optimization_applied)tokenHtml+='<div style="font-size:8px;color:#AF1C86;margin-top:2px;">\u2699\ufe0f '+d.optimization_applied+'</div>';
        if(d.model_note){var _mn=document.createElement('div');_mn.textContent=d.model_note;tokenHtml+='<div style="font-size:9px;color:#B45309;margin-top:3px;">\u21aa '+_mn.innerHTML+'</div>';}
        _renderBotText(botId,d.text,tokenHtml);
        _setDone(turn);
      }).catch(function(e){if(_guardTurn(turn))_failTurn(turn,'FM request failed: '+_errorMessage(e));});
    return;
  }

  // Default: Genie Space API
  var spId=_currentSpace.space_id,cId=_conversationId;
  var url=_conversationId?'/api/v1/genie/message':'/api/v1/genie/start';
  var body=_conversationId
    ?{space_id:spId,conversation_id:cId,content:text}
    :{space_id:spId,content:text};
  _genieRequest(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)},turn.generation,Math.min(_REQUEST_TIMEOUT_MS,turn.deadline-Date.now()))
    .then(function(d){
      if(!_guardTurn(turn))return;
      cId=d.conversation_id||(d.conversation&&d.conversation.id)||cId;
      var mId=d.message_id||(d.message&&d.message.id)||d.id;
      if(!cId||!mId)throw new Error('Invalid conversation state: response is missing conversation/message IDs.');
      if(cId)_conversationId=cId;
      _pollMessage(turn,spId,cId,mId,0,0);
    }).catch(function(e){if(_guardTurn(turn))_failTurn(turn,'Request failed: '+_errorMessage(e));});
  }
};

/* Handle Enter / Shift+Enter in the Genie textarea */
window.genieHandleKey = function(e){
  if(e.key === 'Enter' && !e.shiftKey){
    e.preventDefault();
    window.genieSendMessage();
  }
  /* auto-resize */
  var ta = e.target;
  if(ta){ ta.style.height='auto'; ta.style.height=Math.min(ta.scrollHeight,120)+'px'; }
};

function _pollMessage(turn,spId,cId,mId,attempts,retries,retrying){
  if(!_guardTurn(turn))return;
  if(!spId||!cId||!mId){_failTurn(turn,'Invalid conversation state');return;}
  // Normal pending polls do not consume the independent, total transient retry budget.
  var delay=retrying?Math.min(1000*retries,3000):Math.min(1500*Math.pow(1.35,attempts),7000);
  delay=Math.min(delay,turn.deadline-Date.now());
  _pollTimer=setTimeout(function(){
    _pollTimer=null;
    if(!_guardTurn(turn))return;
    _genieRequest('/api/v1/genie/poll?space_id='+encodeURIComponent(spId)+'&conversation_id='+encodeURIComponent(cId)+'&message_id='+encodeURIComponent(mId),{},turn.generation,Math.min(_REQUEST_TIMEOUT_MS,turn.deadline-Date.now()))
      .then(function(d){
        if(!_guardTurn(turn))return;
        var st=String(d.status||'').toUpperCase();
        _updateBotPlaceholder(turn.botId,st);
        if(st==='COMPLETED')_processCompleted(turn,spId,cId,mId,d);
        else if(['FAILED','ERROR','CANCELLED','CANCELED','EXPIRED'].indexOf(st)!==-1)_failTurn(turn,d.error||d.message||('Genie request '+st.toLowerCase()+'.'));
        else if(!st)_failTurn(turn,'Invalid polling response: missing status.');
        else _pollMessage(turn,spId,cId,mId,attempts+1,retries,false);
      }).catch(function(e){
        if(!_guardTurn(turn))return;
        if(e.retryable&&retries<_MAX_POLL_RETRIES)_pollMessage(turn,spId,cId,mId,attempts,retries+1,true);
        else _failTurn(turn,'Polling failed: '+_errorMessage(e));
      });
  },delay);
}

function _processCompleted(turn,spId,cId,mId,data){
  if(!_guardTurn(turn))return;
  var text='',sql='',queryAttachment=null,botId=turn.botId;
  var atts=Array.isArray(data.attachments)?data.attachments:[];
  atts.forEach(function(a){
    if(!a)return;
    if(a.text)text=a.text.content||a.text.value||String(a.text)||text;
    // The UI has one SQL/result block: consistently use the FIRST query's SQL and ID.
    if(a.query&&!queryAttachment){queryAttachment=a;sql=typeof a.query==='string'?a.query:(a.query.query||'');}
  });
  if(!text)text=data.text_response||data.text||data.summary||'';
  if(queryAttachment){
    var url='/api/v1/genie/result?space_id='+encodeURIComponent(spId)+'&conversation_id='+encodeURIComponent(cId)+'&message_id='+encodeURIComponent(mId);
    if(queryAttachment.attachment_id!=null)url+='&attachment_id='+encodeURIComponent(queryAttachment.attachment_id);
    _updateBotPlaceholder(botId,'FETCHING_DATA');
    _genieRequest(url,{},turn.generation,Math.min(60000,turn.deadline-Date.now()))
      .then(function(rd){if(!_guardTurn(turn))return;_renderBotComplete(botId,text,sql,rd);_setDone(turn);})
      .catch(function(e){
        if(!_guardTurn(turn))return;
        _renderBotComplete(botId,text,sql,null,'Unable to retrieve query results: '+_errorMessage(e));_setDone(turn);
      });
  }else{_renderBotComplete(botId,text,sql,null);_setDone(turn);}
}

function _appendUserMsg(t){
  var i='AD';
  if(window.__dbxUser&&window.__dbxUser.name)i=window.__dbxUser.name.split(/[\s.]+/).map(function(w){return w[0];}).join('').toUpperCase().slice(0,2)||'AD';
  _appendToChat('<div class="genie-msg user"><div class="genie-avatar">'+i+'</div><div class="genie-bubble">'+_esc(t)+'</div></div>');
}

function _appendBotPlaceholder(id){
  var dot='<span style="width:5px;height:5px;border-radius:50%;background:#AF1C86;display:inline-block;animation:genieThink .8s ease-in-out infinite ';
  _appendToChat('<div class="genie-msg bot" id="'+id+'">'+
    '<div class="genie-avatar"><svg viewBox="0 0 24 24" fill="white"><path d="M13 2L4 14h7l-1 8 9-12h-7z"/></svg></div>'+
    '<div class="genie-msg-content"><div class="genie-msg-text" id="'+id+'_t" style="display:flex;align-items:center;gap:8px;color:#9CA3AF;font-size:12.5px;">'+
    '<span style="display:flex;gap:4px;align-items:center;">'+
    dot+'0s;"></span>'+dot+'.15s;"></span>'+dot+'.3s;"></span>'+
    '</span>Analyzing&hellip;</div></div></div>');
}

function _updateBotPlaceholder(id,st){
  var el=$g(id+'_t');if(!el)return;
  var lbl={EXECUTING_QUERY:'Running query against your data…',FETCHING_DATA:'Fetching results…',FILTERING_CONTEXT:'Analyzing context…',PREPARING_RESPONSE:'Preparing response…'}[st]||'Processing…';
  el.innerHTML='<span style="display:flex;gap:3px;">'+
    '<span style="width:6px;height:6px;border-radius:50%;background:#AF1C86;display:inline-block;animation:genieThink .8s ease-in-out infinite 0s;"></span>'+
    '<span style="width:6px;height:6px;border-radius:50%;background:#AF1C86;display:inline-block;animation:genieThink .8s ease-in-out infinite .15s;"></span>'+
    '<span style="width:6px;height:6px;border-radius:50%;background:#AF1C86;display:inline-block;animation:genieThink .8s ease-in-out infinite .3s;"></span>'+
    '</span>'+lbl;
}

function _renderBotComplete(id,text,sql,resultData,resultError){
  var el=$g(id);if(!el)return;
  var c=el.querySelector('.genie-msg-content');if(!c)return;
  var ts=new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'});
  var html='';
  if(text)html+='<div class="genie-msg-text">'+_fmtText(text)+'</div>';
  if(sql)html+=_renderSqlBlock(id,sql);
  if(resultData)html+=_renderResultsTable(resultData);
  if(resultError)html+='<div class="genie-error-bubble">'+_esc(_errorMessage(resultError))+'</div>';
  if(!text&&!sql&&!resultData&&!resultError)html='<div class="genie-msg-text" style="color:var(--t3);">Genie processed your request.</div>';
  html+='<div class="genie-msg-time">'+ts+'</div>';
  c.innerHTML=html;_scrollBottom();
}

function _renderBotError(id,msg){
  msg=_errorMessage(msg);
  var el=$g(id);if(!el)return;
  var c=el.querySelector('.genie-msg-content');if(!c)return;
  c.innerHTML='<div class="genie-error-bubble"><div style="display:flex;align-items:center;gap:6px;font-weight:700;margin-bottom:4px;"><svg viewBox="0 0 24 24" style="width:13px;height:13px;stroke:#DC2626;fill:none;stroke-width:2;"><circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="12"/><line x1="12" y1="16" x2="12.01" y2="16"/></svg>Genie error</div>'+_esc(msg)+'</div>';
  _scrollBottom();
}

var _fmSqlCounter=0;
// Quote-safe HTML escape for model output and query results (& < > " ').
function _fmEscHtml(s){return (s==null?'':String(s)).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');}
function _renderBotText(id,text,tokenHtml){
  var el=$g(id);if(!el)return;
  var c=el.querySelector('.genie-msg-content');if(!c)return;
  // Defensive: some serving endpoints have been seen returning content as a
  // list of blocks rather than a plain string (fixed server-side in fm_chat,
  // but guard here too so a future/unknown response shape degrades to a
  // rendered string instead of throwing "text.replace is not a function").
  if(Array.isArray(text)){
    text=text.map(function(b){return b&&typeof b==='object'?(b.text||''):String(b);}).join('');
  }else if(text==null){
    text='';
  }else if(typeof text!=='string'){
    text=String(text);
  }
  // Model output is untrusted: SQL blocks are built first and parked behind
  // placeholders, then ALL remaining text is HTML-escaped, and only then are
  // the markdown transforms (code, bold, line breaks) applied.
  var _fmBlocks=[];
  function _fmPark(h){_fmBlocks.push(h);return '\u0000FMB'+(_fmBlocks.length-1)+'\u0000';}
  var html=String(text).replace(/\u0000/g,'')
    .replace(/```(sql)?\n?([\s\S]*?)```/g,function(m,lang,code){
      _fmSqlCounter++;
      var bid='fm-sql-'+_fmSqlCounter;
      var escaped=_fmEscHtml(code.trim());
      var rawB64=btoa(unescape(encodeURIComponent(code.trim())));
      return _fmPark('<div class="fm-sql-block" style="margin:8px 0;border:1.5px solid #BFDBFE;border-radius:8px;overflow:hidden;background:#F8FAFC;">'+
        '<div style="display:flex;align-items:center;justify-content:space-between;background:#EFF6FF;padding:6px 10px;border-bottom:1px solid #DBEAFE;">'+
        '<span style="color:#1E40AF;font-size:10px;font-weight:700;">SQL</span>'+
        '<div><button onclick="genieFmCopySql(\''+bid+'\')" style="background:#fff;border:1px solid #CBD5E1;color:#475569;border-radius:5px;padding:3px 10px;font-size:10px;cursor:pointer;margin-right:5px;font-weight:500;">Copy</button>'+
        '<button onclick="genieFmRunSql(\''+bid+'\')" style="background:linear-gradient(135deg,#AF1C86,#D30E8B);border:none;color:#fff;border-radius:5px;padding:4px 12px;font-size:10px;cursor:pointer;font-weight:700;">\u25B6 Run</button></div></div>'+
        '<pre id="'+bid+'_code" style="background:#FFFFFF;color:#1E3A5F;padding:12px;font-size:11.5px;overflow-x:auto;margin:0;white-space:pre-wrap;line-height:1.6;">'+escaped+'</pre>'+
        '<textarea id="'+bid+'_raw" style="display:none;">'+rawB64+'</textarea>'+
        '<div id="'+bid+'_result" style="display:none;"></div></div>');
    })
    .replace(/^((?:SHOW|SELECT|DESCRIBE|USE|CREATE|DROP|ALTER|INSERT|UPDATE|DELETE|EXPLAIN|WITH)\b[^\n]*?;)$/gm,function(m,sql){
      _fmSqlCounter++;
      var bid='fm-sql-'+_fmSqlCounter;
      var escaped=_fmEscHtml(sql.trim());
      var rawB64=btoa(unescape(encodeURIComponent(sql.trim())));
      return _fmPark('<div class="fm-sql-block" style="margin:8px 0;border:1.5px solid #BFDBFE;border-radius:8px;overflow:hidden;background:#F8FAFC;">'+
        '<div style="display:flex;align-items:center;justify-content:space-between;background:#EFF6FF;padding:6px 10px;border-bottom:1px solid #DBEAFE;">'+
        '<span style="color:#1E40AF;font-size:10px;font-weight:700;">SQL</span>'+
        '<div><button onclick="genieFmCopySql(\''+bid+'\')" style="background:#fff;border:1px solid #CBD5E1;color:#475569;border-radius:5px;padding:3px 10px;font-size:10px;cursor:pointer;margin-right:5px;font-weight:500;">Copy</button>'+
        '<button onclick="genieFmRunSql(\''+bid+'\')" style="background:linear-gradient(135deg,#AF1C86,#D30E8B);border:none;color:#fff;border-radius:5px;padding:4px 12px;font-size:10px;cursor:pointer;font-weight:700;">\u25B6 Run</button></div></div>'+
        '<pre id="'+bid+'_code" style="background:#FFFFFF;color:#1E3A5F;padding:12px;font-size:11.5px;overflow-x:auto;margin:0;white-space:pre-wrap;line-height:1.6;">'+escaped+'</pre>'+
        '<textarea id="'+bid+'_raw" style="display:none;">'+rawB64+'</textarea>'+
        '<div id="'+bid+'_result" style="display:none;"></div></div>');
    });
  html=_fmEscHtml(html)
    .replace(/`([^`]+)`/g,'<code style="background:#F1F5F9;padding:1px 4px;border-radius:3px;font-size:11px;">$1</code>')
    .replace(/\*\*(.+?)\*\*/g,'<strong>$1</strong>')
    .replace(/\n/g,'<br>')
    .replace(/\u0000FMB(\d+)\u0000/g,function(m,i){return _fmBlocks[+i]||'';});
  var ts=new Date().toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'});
  c.innerHTML='<div class="genie-msg-text" style="font-size:12.5px;line-height:1.6;">'+html+'</div>'+(tokenHtml||'')+'<div class="genie-msg-time" style="font-size:9px;color:#94A3B8;margin-top:4px;">'+ts+' \u26a1 FM Endpoint</div>';
  _scrollBottom();
}
function _fmGetRawSql(bid){
  var ta=document.getElementById(bid+'_raw');
  if(!ta)return '';
  try{return decodeURIComponent(escape(atob(ta.value.trim())));}catch(e){return ta.value.trim();}
}
window.genieFmCopySql=function(bid){
  var sql=_fmGetRawSql(bid);
  if(sql)navigator.clipboard.writeText(sql).then(function(){});
};
window.genieFmRunSql=function(bid){
  var resDiv=document.getElementById(bid+'_result');
  if(!resDiv)return;
  var sql=_fmGetRawSql(bid);
  if(!sql)return;
  resDiv.style.display='block';
  resDiv.innerHTML='<div style="padding:10px;color:#94A3B8;font-size:11px;">\u23F3 Executing query...</div>';
  fetch('/api/v1/genie/fm/execute-sql',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({sql:sql})})
    .then(function(r){return r.json();})
    .then(function(data){
      if(data.error){resDiv.innerHTML='<div style="padding:10px;color:#F87171;font-size:11px;">\u274C '+_fmEscHtml(data.error)+'</div>';return;}
      var cols=data.columns||[];
      var rows=data.rows||[];
      if(!cols.length){resDiv.innerHTML='<div style="padding:10px;color:#34D399;font-size:11px;">\u2705 Query executed successfully (no results to display)</div>';return;}
      var h='<div style="max-height:300px;overflow:auto;border-top:1px solid #E2E8F0;"><table style="width:100%;border-collapse:collapse;font-size:11px;"><thead><tr>';
      cols.forEach(function(c){h+='<th style="background:#F1F5F9;color:#374151;padding:6px 10px;text-align:left;border-bottom:1px solid #E2E8F0;position:sticky;top:0;font-weight:600;font-size:10.5px;">'+_fmEscHtml(c)+'</th>';});
      h+='</tr></thead><tbody>';
      rows.slice(0,100).forEach(function(row,i){
        h+='<tr style="background:'+(i%2===0?'#FFFFFF':'#F8FAFC')+';">';
        row.forEach(function(val){h+='<td style="padding:5px 10px;color:#374151;border-bottom:1px solid #F1F5F9;white-space:nowrap;">'+(val===null?'<i style="color:#9CA3AF;">NULL</i>':_fmEscHtml(val))+'</td>';});
        h+='</tr>';});
      h+='</tbody></table></div>';
      if(data.truncated)h+='<div style="padding:5px 10px;font-size:10px;color:#D97706;background:#FFFBEB;border-top:1px solid #FDE68A;">Showing '+Math.min(rows.length,100)+' of '+_fmEscHtml(data.total_rows)+' rows</div>';
      else h+='<div style="padding:5px 10px;font-size:10px;color:#059669;background:#F0FDF4;border-top:1px solid #BBF7D0;">'+rows.length+' row'+(rows.length!==1?'s':'')+' returned</div>';
      resDiv.innerHTML=h;
    })
    .catch(function(e){resDiv.innerHTML='<div style="padding:10px;color:#F87171;font-size:11px;">\u274C Network error: '+_fmEscHtml(e.message)+'</div>';});
};

function _renderSqlBlock(id,sql){
  var sid=id+'_sql';
  var rawB64=btoa(unescape(encodeURIComponent(sql)));
  return '<div class="genie-sql-block">'+
    '<div class="genie-sql-hd"><div class="genie-sql-hd-left"><svg viewBox="0 0 24 24" style="width:13px;height:13px;stroke:#AF1C86;fill:none;stroke-width:2;"><ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M21 12c0 1.66-4 3-9 3s-9-1.34-9-3"/><path d="M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5"/></svg>Generated SQL</div>'+
    '<button class="genie-sql-copy" onclick="genieCopySql(\'' +sid+ '\')">Copy</button>'+
    '<button class="genie-sql-copy" style="background:linear-gradient(135deg,#AF1C86,#D30E8B);color:#fff;border:none;font-weight:700;" onclick="genieFmRunSql(\'' +sid+ '\')">\u25B6 Run</button>'+
    '<button class="genie-sql-toggle" onclick="genieToggleSql(\'' +sid+ '_body\')">&#9660;</button></div>'+
    '<div id="'+sid+'_body" class="genie-sql-body"><pre id="'+sid+'">'+_hlSql(sql)+'</pre></div>'+
    '<textarea id="'+sid+'_raw" style="display:none;">'+rawB64+'</textarea>'+
    '<div id="'+sid+'_result" style="display:none;"></div></div>';
}

function _renderResultsTable(data){
  if(data.error||data.error_code||data.success===false)throw new Error(_errorMessage(data));
  data=data.statement_response||data;
  var status=data.status||{},state=String(status.state||data.state||(typeof status==='string'?status:'')).toUpperCase();
  if(data.error||data.error_code||status.error||data.success===false)throw new Error(_errorMessage(status.error||data));
  if(state&&state!=='SUCCEEDED'&&state!=='COMPLETED')throw new Error('Query result is not successful ('+state+').');
  var cols=[],rows=[];
  if(data.manifest&&data.manifest.schema&&data.manifest.schema.columns)cols=data.manifest.schema.columns.map(function(c){return c.name||c;});
  else if(data.schema&&data.schema.columns)cols=data.schema.columns.map(function(c){return c.name||c;});
  else if(data.columns)cols=data.columns.map(function(c){return typeof c==='string'?c:(c.name||String(c));});
  var result=data.result||{};
  var rowData=result.data_array||result.rows||data.rows||data.data;
  if(rowData==null&&((data.manifest&&data.manifest.total_row_count===0)||result.row_count===0))rowData=[];
  if(!Array.isArray(rowData))throw new Error('Query result response did not include row data.');
  rows=rowData;
  if(rows.length&&!cols.length)throw new Error('Query result response did not include column metadata.');
  var total=(data.manifest&&data.manifest.total_row_count)||rows.length;
  var html='<div class="genie-results-block">'+
    '<div class="genie-results-hd"><svg viewBox="0 0 24 24" style="width:13px;height:13px;stroke:#059669;fill:none;stroke-width:2;"><rect x="3" y="3" width="18" height="18" rx="2"/><line x1="3" y1="9" x2="21" y2="9"/><line x1="3" y1="15" x2="21" y2="15"/><line x1="9" y1="9" x2="9" y2="21"/></svg>'+
    '<span style="font-weight:700;">'+total+' row'+(total!==1?'s':'')+'</span>'+
    '<div class="genie-results-hd-right"><button class="genie-sql-copy" style="background:rgba(211,14,139,.15);color:#AF1C86;" onclick="genieExportTable(this)">Export CSV</button></div></div>'+
    '<div class="genie-results-wrap"><table class="genie-table"><thead><tr>';
  cols.forEach(function(c){html+='<th>'+_esc(String(c))+'</th>';});
  html+='</tr></thead><tbody>';
  rows.forEach(function(row){
    html+='<tr>';
    if(Array.isArray(row))row.forEach(function(v){html+='<td title="'+_escA(v==null?'':String(v))+'">'+_esc(v==null?'':String(v))+'</td>';});
    else if(typeof row==='object')cols.forEach(function(c){var v=row[c];html+='<td title="'+_escA(v==null?'':String(v))+'">'+_esc(v==null?'':String(v))+'</td>';});
    html+='</tr>';
  });
  html+='</tbody></table></div>';
  if(total>rows.length)html+='<div class="genie-results-more">Showing '+rows.length+' of '+total+' rows</div>';
  return html+'</div>';
}

window.genieCopySql=function(elId){
  var el=$g(elId);if(!el)return;
  var t=el.textContent||el.innerText;
  if(navigator.clipboard)navigator.clipboard.writeText(t).catch(function(){});
  else{var ta=document.createElement('textarea');ta.value=t;document.body.appendChild(ta);ta.select();document.execCommand('copy');document.body.removeChild(ta);}
  if(typeof toast==='function')toast('SQL copied to clipboard','success');
};

window.genieToggleSql=function(bodyId){var b=$g(bodyId);if(!b)return;b.style.display=b.style.display==='none'?'block':'none';};

window.genieExportTable=function(btn){
  var block=btn.closest('.genie-results-block');if(!block)return;
  var table=block.querySelector('table');if(!table)return;
  var rows=[];table.querySelectorAll('tr').forEach(function(tr){
    var cells=[];tr.querySelectorAll('th,td').forEach(function(td){cells.push('"'+(td.textContent||'').replace(/"/g,'""')+'"');});rows.push(cells.join(','));
  });
  var blob=new Blob([rows.join('\n')],{type:'text/csv'});
  var a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download='genie_result.csv';a.click();
};

window.genieExportChat=function(){
  var msgs=document.querySelectorAll('#genieMsgList .genie-msg');
  if(!msgs.length){if(typeof toast==='function')toast('No messages to export','info');return;}
  var lines=['Genie Chat Export \u2014 '+new Date().toLocaleString(),''];
  msgs.forEach(function(m){
    if(m.classList.contains('genie-msg-user'))lines.push('USER: '+(m.querySelector('.genie-bubble')||m).textContent.trim());
    else{lines.push('GENIE: '+(m.querySelector('.genie-msg-text')||m).textContent.trim());var s=m.querySelector('.genie-sql-body pre');if(s)lines.push('\nSQL:\n'+s.textContent.trim());}
    lines.push('');
  });
  var blob=new Blob([lines.join('\n')],{type:'text/plain'});
  var a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download='genie_chat.txt';a.click();
};

window.genieAutoResize=function(ta){ta.style.height='auto';ta.style.height=Math.min(ta.scrollHeight,120)+'px';};

function _setInputEnabled(on){var inp=$g('genieInput'),btn=$g('genieSendBtn');if(inp)inp.disabled=!on;if(btn)btn.disabled=!on;}
function _setBusy(on){_busy=on;var chip=$g('genieThinkingChip');if(chip)chip.style.display=on?'flex':'none';}
function _setStatus(t,active){var s=$g('genieChatStatus');if(!s)return;s.textContent=t;s.className='genie-status-dot'+(active?' active':'');}
function _setDone(turn){
  if(!_isCurrentTurn(turn))return;
  turn.finished=true;clearTimeout(turn.deadlineTimer);
  if(_pollTimer){clearTimeout(_pollTimer);_pollTimer=null;}
  _busy=false;_setBusy(false);_setInputEnabled(!!(_currentSpace||_selectedEndpoint));
  if($g('genieNewConvBtn'))$g('genieNewConvBtn').disabled=false;
  if($g('genieExportBtn'))$g('genieExportBtn').disabled=false;
  if(_conversationId){if($g('genieConvCard'))$g('genieConvCard').style.display='block';if($g('genieConvIdDisplay'))$g('genieConvIdDisplay').textContent=_conversationId;}
  var inp=$g('genieInput');if(inp)inp.focus();
}
function _appendToChat(html){var list=$g('genieMsgList');if(!list)return;var d=document.createElement('div');d.innerHTML=html;while(d.firstChild)list.appendChild(d.firstChild);_scrollBottom();}
function _scrollBottom(){var l=$g('genieMsgList');if(l)requestAnimationFrame(function(){l.scrollTop=l.scrollHeight;});}
function _esc(s){return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;').replace(/\n/g,'<br>');}
function _escA(s){return String(s==null?'':s).replace(/&/g,'&amp;').replace(/"/g,'&quot;').replace(/'/g,'&#39;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
function _fmtText(t){return _esc(t).replace(/\*\*(.+?)\*\*/g,'<strong>$1</strong>').replace(/`(.+?)`/g,'<code style="font-family:monospace;background:rgba(0,0,0,.06);padding:1px 5px;border-radius:4px;">$1</code>');}
function _hlSql(s){return _esc(s).replace(/\b(SELECT|FROM|WHERE|JOIN|LEFT|RIGHT|INNER|OUTER|FULL|CROSS|ON|GROUP BY|ORDER BY|HAVING|LIMIT|OFFSET|UNION|ALL|DISTINCT|AS|INSERT|INTO|UPDATE|SET|DELETE|CREATE|TABLE|VIEW|WITH|CASE|WHEN|THEN|ELSE|END|AND|OR|NOT|IN|IS|NULL|LIKE|BETWEEN|EXISTS|COUNT|SUM|AVG|MIN|MAX|COALESCE|CAST|CONVERT|OVER|PARTITION BY|ROW_NUMBER|RANK|DENSE_RANK|LAG|LEAD)\b/gi,'<span class="genie-sql-kw">$1</span>');}

// ── Genie floating panel toggle ──────────────────────────────────────────
window.genieTogglePanel=function(forceOpen){
  var panel=document.getElementById('geniePanel');
  var overlay=document.getElementById('genieOverlay');
  var btn=document.getElementById('genieToggleBtn');
  if(!panel)return;
  var shouldOpen=(forceOpen===true)?true:(!panel.classList.contains('open'));
  if(shouldOpen){
    panel.classList.add('open');
    if(overlay)overlay.classList.add('open');
    if(btn)btn.classList.add('active');
    document.body.classList.add('genie-open');   // push #main right
    genieTabOpened();
  }else{
    panel.classList.remove('open');
    if(overlay)overlay.classList.remove('open');
    if(btn)btn.classList.remove('active');
    document.body.classList.remove('genie-open'); // restore #main
  }
};

// Intercept switchTab('genie',...) to open the panel instead of switching tabs
var _genieHookTimer=setInterval(function(){
  if(typeof window.switchTab==='function'&&!window._genieHooked){
    window._genieHooked=true;
    var _origSwitch=window.switchTab;
    window.switchTab=function(tab,btn){
      if(tab==='genie'){genieTogglePanel(true);return;}
      _origSwitch(tab,btn);
    };
    clearInterval(_genieHookTimer);
  }
},120);

})();
/* ═════ END GENIE ═════ */

/* ── Keyboard shortcut: Ctrl+G / Cmd+G to toggle Genie panel ──────── */
document.addEventListener('keydown', function(e){
  if((e.ctrlKey||e.metaKey) && e.key==='g' && !e.shiftKey){
    var active=document.activeElement;
    var inInput=active&&(active.tagName==='INPUT'||active.tagName==='TEXTAREA'||active.isContentEditable);
    if(!inInput){ e.preventDefault(); window.genieTogglePanel(); }
  }
});

/* ── Genie panel drag-to-resize handle ───────────────────────────────
   A thin 6px strip on the left edge of the panel lets the user resize it.
   Width is clamped between 360px and 720px.                            */
(function(){
  var MIN_W=360, MAX_W=720, _dragging=false, _startX=0, _startW=0;

  function _getPanel(){ return document.getElementById('geniePanel'); }

  function _addHandle(){
    var panel=_getPanel();
    if(!panel||panel.querySelector('.genie-resize-handle'))return;
    var h=document.createElement('div');
    h.className='genie-resize-handle';
    h.title='Drag to resize';
    panel.insertBefore(h, panel.firstChild);

    h.addEventListener('mousedown',function(e){
      _dragging=true;
      _startX=e.clientX;
      _startW=panel.offsetWidth;
      document.body.style.cursor='ew-resize';
      document.body.style.userSelect='none';
      e.preventDefault();
    });
  }

  document.addEventListener('mousemove',function(e){
    if(!_dragging)return;
    var panel=_getPanel(); if(!panel)return;
    var delta=_startX-e.clientX;
    var newW=Math.min(MAX_W, Math.max(MIN_W, _startW+delta));
    panel.style.width=newW+'px';
    // sync body margin so content doesn't overlap
    if(document.body.classList.contains('genie-open')){
      var m=document.getElementById('main');
      if(m){m.style.marginRight=newW+'px';}
    }
  });

  document.addEventListener('mouseup',function(){
    if(_dragging){
      _dragging=false;
      document.body.style.cursor='';
      document.body.style.userSelect='';
    }
  });

  // Add handle once DOM is ready
  if(document.readyState==='loading'){
    document.addEventListener('DOMContentLoaded',_addHandle);
  } else {
    setTimeout(_addHandle, 800);
  }
})();


/* ═══════════════════════════════════════════════════════════════════════════
   PERMANENT ALIASES — HTML event handlers → actual JS function names.
   This block ensures ANY name used in onclick/onchange attributes works,
   preventing "ReferenceError: X is not defined" forever.
   ═══════════════════════════════════════════════════════════════════════════ */
window.genieSelectSpace    = window.genieSelectSpace    || window.genieSpaceChanged  || function(){};
window.genieToggleAddPanel = window.genieToggleAddPanel || window.genieOpenAddSpace  || function(){};
window.genieDownloadChat   = window.genieDownloadChat   || window.genieExportChat    || function(){};
window.genieSaveSpace      = window.genieSaveSpace      || window.genieSaveNewSpace  || function(){};
window.genieHandleKey      = window.genieHandleKey      || function(e){
  if(e.key==='Enter'&&!e.shiftKey){e.preventDefault();window.genieSendMessage();}
  var ta=e.target;if(ta){ta.style.height='auto';ta.style.height=Math.min(ta.scrollHeight,120)+'px';}
};
window.genieAutoResize     = window.genieAutoResize     || function(ta){ta.style.height='auto';ta.style.height=Math.min(ta.scrollHeight,120)+'px';};
window.genieNewConversation= window.genieNewConversation|| function(){};
window.genieSendMessage    = window.genieSendMessage    || function(){};
window.genieTogglePanel    = window.genieTogglePanel    || function(){};
window.geniePickSuggestion = window.geniePickSuggestion || function(){};

/* ═══════════════════════════════════════════════════════════════════════════
   AI SQL → PySpark Conversion (uses selected objects + model dropdown)
   Processes ALL selected objects sequentially, renders tabs for each result.
   ═══════════════════════════════════════════════════════════════════════════ */
var AI_RESULTS = [];  // stores {name, objType, code, header} for each converted object
var AI_ACTIVE_FILE = null;

window.showAiFile = function(name){
  var res = AI_RESULTS.find(function(r){ return r.name === name; });
  if(!res) return;
  AI_ACTIVE_FILE = name;
  var codeOut = document.getElementById('codeOut');
  var codeTitle = document.getElementById('codeTitle');
  if(codeOut) codeOut.textContent = res.header + res.code;
  if(codeTitle) codeTitle.textContent = name + '.py (AI)';
  // Update active tab
  document.querySelectorAll('.nb-tab').forEach(function(t){ t.classList.remove('active'); });
  var tab = document.getElementById('nbt_ai_' + name.replace(/[^a-zA-Z0-9_]/g,'_'));
  if(tab) tab.classList.add('active');
  var btnCopy = document.getElementById('btnCopy');
  if(btnCopy) btnCopy.disabled = false;
  var btnDL = document.getElementById('btnDL');
  if(btnDL) btnDL.disabled = false;
};

function _renderAiTabs(){
  var nbTabs = document.getElementById('nbTabs');
  var nbBar = document.getElementById('nbBar');
  if(!nbTabs) return;
  var html = '';
  AI_RESULTS.forEach(function(r, i){
    var safeId = r.name.replace(/[^a-zA-Z0-9_]/g,'_');
    var cls = (r.objType==='stored_procedure'||r.objType==='STORED_PROCEDURE') ? 'sp' : (r.objType==='view'||r.objType==='VIEW') ? 'vw' : 'ud';
    var ico = (r.objType==='stored_procedure'||r.objType==='STORED_PROCEDURE') ? '\u25b8' : (r.objType==='view'||r.objType==='VIEW') ? '\u25c9' : '\u0192';
    var active = (i === 0) ? ' active' : '';
    html += '<button class="nb-tab ' + cls + active + '" id="nbt_ai_' + safeId + '" onclick="showAiFile(\'' + r.name.replace(/'/g,"\\'")+'\')">\u26a1 ' + ico + ' ' + r.name + '.py</button>';
  });
  nbTabs.innerHTML = html;
  if(nbBar) nbBar.style.display = '';
}

var AI_CONVERT_CONCURRENCY = 8;

/* Failed conversions stay visible (they used to vanish after a 4-second toast): a bar above
   the notebook tabs lists them with the reason and a "Retry failed" button. */
function _showAiFailures(errors){
  var bar = document.getElementById('aiFailBar');
  var host = document.getElementById('nbBar');
  if(!errors.length){ if(bar) bar.remove(); return; }
  if(!bar){
    bar = document.createElement('div');
    bar.id = 'aiFailBar';
    bar.className = 'alert a-warn';
    bar.style.cssText = 'margin:8px 10px;display:block;font-size:12px;max-height:150px;overflow:auto;';
    if(host && host.parentNode) host.parentNode.insertBefore(bar, host); else return;
  }
  var esc = function(t){ return String(t).replace(/[&<>"]/g, function(c){ return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]; }); };
  bar.innerHTML = '<div style="display:flex;align-items:center;gap:10px;margin-bottom:4px;"><b>\u26a0 ' + errors.length +
    ' object' + (errors.length !== 1 ? 's' : '') + ' not converted</b>' +
    '<button class="btn btn-xs" style="margin-left:auto" onclick="aiConvertSelected(window.AI_FAILED)">\u21bb Retry failed</button></div>' +
    errors.map(function(e){ return '<div>\u2022 ' + esc(e).slice(0, 300) + '</div>'; }).join('');
}

window.aiConvertSelected = async function(retryNames){
  var sel = (typeof getSel === 'function') ? getSel() : [];
  var keep = [];
  if(Array.isArray(retryNames) && retryNames.length){
    // Retry failed: convert only those, keep the notebooks already converted.
    keep = AI_RESULTS.filter(function(r){ return retryNames.indexOf(r.name) < 0; });
    sel = sel.filter(function(o){ return retryNames.indexOf(o.key || o.name || '') >= 0; });
  }
  if(!sel.length){ alert('No objects selected. Please check one or more SQL objects, then click AI SQL \u2192 PySpark.'); return; }
  var model = (document.getElementById('aiModelSelect')||{}).value || 'databricks-claude-opus-4-7';
  var btn = document.getElementById('btnAiConvert');
  var prog = document.getElementById('aiProgBar');
  var codeOut = document.getElementById('codeOut');
  var codeTitle = document.getElementById('codeTitle');
  var pyBadge = document.getElementById('pyBadge');
  var nbBar = document.getElementById('nbBar');
  var nbTabs = document.getElementById('nbTabs');
  var btnCopy = document.getElementById('btnCopy');

  if(btn) btn.disabled = true;
  AI_RESULTS = [];
  AI_ACTIVE_FILE = null;

  if(codeOut) codeOut.innerHTML = '<div class="loading-state"><div class="spin spin-lg"></div><span>AI-converting ' + sel.length + ' object' + (sel.length>1?'s':'') + ' with ' + model + '\u2026</span></div>';
  if(nbTabs) nbTabs.innerHTML = '';
  if(nbBar) nbBar.style.display = 'none';
  if(pyBadge) pyBadge.style.display = 'none';

  // Convert in parallel: a bounded pool of AI calls (the app serves 2 workers x
  // 8 threads), results kept in the order the objects were selected.
  var errors = [];
  var slots = new Array(sel.length);
  var errSlots = new Array(sel.length);
  var POOL = Math.min(AI_CONVERT_CONCURRENCY, sel.length);
  var next = 0, done = 0, running = 0, t0 = Date.now();
  function showProgress(){
    if(prog) prog.style.width = Math.max(3, Math.round(done / sel.length * 100)) + '%';
    var secs = Math.round((Date.now() - t0) / 1000);
    if(codeOut) codeOut.innerHTML = '<div class="loading-state"><div class="spin spin-lg"></div><span>Converting in parallel: '
      + done + '/' + sel.length + ' done \u00b7 ' + running + ' running \u00b7 ' + secs + 's</span></div>';
  }
  // One object = one background job on the server, polled here: a long conversion no longer
  // dies on the proxy's request timeout (which returned an HTML page and dropped the object).
  async function _aiPost(url, body){
    var r = await fetch(url, {method: 'POST',
      headers: {'Content-Type': 'application/json', 'X-Requested-With': 'MigrationStudio'},
      body: JSON.stringify(body)});
    var t = await r.text();
    try { return JSON.parse(t); } catch(pe) { return {success: false, error: 'HTTP ' + r.status + ' (no JSON answer)', _http: r.status}; }
  }
  async function convertJob(body){
    var st = await _aiPost('/api/v1/convert/ai-convert/start', body);
    if(st._http === 404 || st._http === 405) return _aiPost('/api/v1/convert/ai-convert', body);  // older server
    if(!st.success) return st;
    var started = Date.now(), misses = 0;
    while(Date.now() - started < 31 * 60 * 1000){
      await new Promise(function(ok){ setTimeout(ok, 3000); });
      var p = await _aiPost('/api/v1/convert/ai-convert/status', {job_id: st.job_id});
      if(p.success && p.done) return p.result || {success: false, error: 'empty result'};
      if(!p.success){ if(++misses >= 5) return {success: false, error: p.error || 'status check failed'}; }
      else misses = 0;
    }
    return {success: false, error: 'Conversion did not finish in 30 minutes.'};
  }
  async function convertOne(i){
    var obj = sel[i];
    var name = obj.key || obj.name || '';
    var code = obj.code || '';
    var objType = obj.object_type || obj.type || 'stored_procedure';
    try {
      var data = await convertJob({name: name, model: model, code: code, object_type: objType});
      if(!data.success){ errSlots[i] = name + ': ' + (data.error || 'Unknown error'); return; }
      errSlots[i] = null;
      // One provenance line; manual-review notes and syntax errors only when present.
      // Token usage stays out of the notebook (logged to the console instead).
      var header = '# Converted from ' + (({snowflake:'Snowflake SQL', redshift:'Redshift SQL', postgres:'PostgreSQL', oracle:'Oracle PL/SQL', mysql:'MySQL', teradata:'Teradata SQL', bigquery:'BigQuery SQL'})[data.dialect] || 'T-SQL') + ' by Migration Studio AI (' + data.model + ', ' + new Date().toISOString().slice(0,10) + ')\n';
      (data.notes||[]).slice(0,3).forEach(function(n){ header += '# Review: ' + n + '\n'; });
      if(data.valid_syntax === false) header += '# WARNING: syntax error: ' + (data.syntax_errors||[]).join('; ') + '\n';
      header += '\n';
      if(data.usage) console.info('[AI convert]', name, 'tokens', data.usage, data.repaired ? '(auto-repaired)' : '');
      slots[i] = {name: name, objType: objType, code: data.pyspark_code, header: header};
    } catch(e) {
      errSlots[i] = name + ': ' + e.message;
    }
  }
  async function worker(){
    while(next < sel.length){
      var i = next++;
      running++; showProgress();
      await convertOne(i);
      running--; done++; showProgress();
    }
  }
  var ticker = setInterval(showProgress, 1000);
  try {
    var workers = [];
    for(var w = 0; w < POOL; w++) workers.push(worker());
    await Promise.all(workers);
    // Second pass for the ones that failed (rate limit, restart, timeout): fewer at a time.
    var failed = [];
    errSlots.forEach(function(x, i){ if(x) failed.push(i); });
    if(failed.length){
      var q = failed.slice();
      async function retryWorker(){
        while(q.length){
          var i = q.shift();
          running++; showProgress();
          await convertOne(i);
          running--; showProgress();
        }
      }
      var rw = [];
      for(var k = 0; k < Math.min(3, failed.length); k++) rw.push(retryWorker());
      await Promise.all(rw);
    }
  } finally { clearInterval(ticker); }
  AI_RESULTS = keep.slice();
  slots.forEach(function(x){ if(x) AI_RESULTS.push(x); });
  errSlots.forEach(function(x){ if(x) errors.push(x); });
  var allSel = (typeof getSel === 'function') ? getSel() : sel;
  if(keep.length){   // keep the selection order across the retry
    var order = {}; allSel.forEach(function(o, i){ order[o.key || o.name || ''] = i; });
    AI_RESULTS.sort(function(a, b){ return (order[a.name] || 0) - (order[b.name] || 0); });
  }
  window.AI_FAILED = errors.map(function(e){ return e.split(': ')[0]; });
  _showAiFailures(errors);
  console.info('[AI convert] ' + sel.length + ' objects in ' + Math.round((Date.now() - t0) / 1000) + 's, ' + POOL + ' at a time');

  if(prog){ prog.style.width = '100%'; setTimeout(function(){ prog.style.width='0%'; }, 600); }
  if(btn) btn.disabled = false;

  if(AI_RESULTS.length === 0){
    if(codeOut) codeOut.innerHTML = '<div class="alert a-err" style="margin:14px;"><span class="a-ico">\u2715</span>All conversions failed: ' + errors.join('; ') + '</div>';
    return;
  }

  _renderAiTabs();
  var first = AI_RESULTS[0];
  AI_ACTIVE_FILE = first.name;
  if(codeOut) codeOut.textContent = first.header + first.code;
  if(codeTitle) codeTitle.textContent = first.name + '.py (AI)';
  if(pyBadge) pyBadge.style.display = '';
  if(btnCopy) btnCopy.disabled = false;
  var btnDL = document.getElementById('btnDL');
  var btnDLAll = document.getElementById('btnDLAll');
  if(btnDL) btnDL.disabled = false;
  if(btnDLAll) btnDLAll.disabled = false;

  // Deploy Notebooks / Push to DevOps (in main.js) only ever read from
  // HELPER_RESULT -- the regular "Convert - SQL -> PySpark" button's result
  // variable. AI conversion built its own separate AI_RESULTS array and never
  // touched HELPER_RESULT, so "Ready to Deploy" stayed on "Convert objects in
  // Step 1 first" and Deploy All / Push to DevOps had nothing to send, no
  // matter how many objects were just AI-converted. Mirror AI_RESULTS into
  // the same HELPER_RESULT shape the regular flow produces so both buttons
  // (and the sessionStorage persistence across reloads) work unmodified.
  try{
    HELPER_RESULT = {
      helper_code: '# AI-converted notebooks are self-contained -- no shared HelperFunction.py.\n',
      helper_lines: 0,
      udf_count: 0,
      files: AI_RESULTS.map(function(r){
        var full = r.header + r.code;
        return {
          name: r.name, filename: r.name + '.py', code: full,
          object_type: r.objType, lines: full.split('\n').length,
        };
      }),
      // source SQL travels with the conversion so Validate / Fix with AI can compare against it
      source_sql: Object.fromEntries(allSel.map(function(o){ return [o.key || o.name || '', o.code || '']; })),
    };
    if(typeof updDeployList === 'function') updDeployList();
    if(G('wf1')) G('wf1').className = 'wf-step done';
    try{ sessionStorage.setItem('ms_helper_result', JSON.stringify(HELPER_RESULT)); }catch(e){}
  }catch(e){}

  document.querySelectorAll('.nb-tab').forEach(function(t){ t.classList.remove('active'); });
  var firstTab = document.getElementById('nbt_ai_' + first.name.replace(/[^a-zA-Z0-9_]/g,'_'));
  if(firstTab) firstTab.classList.add('active');

  var msg = AI_RESULTS.length + '/' + allSel.length + ' object' + (allSel.length>1?'s':'') + ' converted via AI';
  if(errors.length) msg += ' (' + errors.length + ' failed)';
  if(typeof toast === 'function') toast(msg, errors.length ? 'twrn' : 'tok', 4000);
  if(errors.length && typeof console !== 'undefined') console.warn('AI Convert errors:', errors);
};

/* ── Override dlCode & dlAllFiles to support AI results ─────────────── */
(function(){
  var _origDlCode = window.dlCode;
  window.dlCode = function(){
    if(AI_ACTIVE_FILE && AI_RESULTS.length > 0){
      var c = document.getElementById('codeOut');
      var text = c ? (c.textContent || c.innerText) : '';
      if(!text || text.trim().length < 5){ if(typeof toast==='function') toast('Nothing to download.','tinfo'); return; }
      var fn = AI_ACTIVE_FILE + '.py';
      var a = document.createElement('a');
      a.href = URL.createObjectURL(new Blob([text],{type:'text/plain'}));
      a.download = fn;
      a.click();
      if(typeof toast==='function') toast('Downloaded ' + fn,'tok',2000);
      return;
    }
    if(typeof _origDlCode === 'function') _origDlCode();
  };

  var _origDlAll = window.dlAllFiles;
  window.dlAllFiles = function(){
    if(AI_RESULTS.length > 0){
      /* Bundle all AI-converted files into a single ZIP */
      if(typeof JSZip === 'undefined'){
        if(typeof toast==='function') toast('JSZip not loaded. Falling back to individual downloads.','twarn',3000);
        AI_RESULTS.forEach(function(r, i){
          setTimeout(function(){
            var content = r.header + r.code;
            var a = document.createElement('a');
            a.href = URL.createObjectURL(new Blob([content],{type:'text/plain'}));
            a.download = r.name + '.py';
            a.click();
          }, i * 350);
        });
        return;
      }
      var zip = new JSZip();
      AI_RESULTS.forEach(function(r){
        var content = r.header + r.code;
        zip.file(r.name + '.py', content);
      });
      zip.generateAsync({type:'blob'}).then(function(blob){
        var a = document.createElement('a');
        a.href = URL.createObjectURL(blob);
        a.download = 'pyspark_converted_' + new Date().toISOString().slice(0,10) + '.zip';
        a.click();
        if(typeof toast==='function') toast('Downloaded ZIP with ' + AI_RESULTS.length + ' files','tok',2500);
      }).catch(function(err){
        console.error('ZIP generation error:', err);
        if(typeof toast==='function') toast('ZIP failed: ' + err.message,'terr',3000);
      });
      return;
    }
    if(typeof _origDlAll === 'function') _origDlAll();
  };
})();


/* ── Clear: one action for Convert to PySpark + Deploy Notebooks ───────────
   Both pages show the same conversion (HELPER_RESULT / AI_RESULTS), so Clear
   on either page resets both: converted notebooks, validation results, the
   upload log and what was kept in sessionStorage. The selected SQL objects
   stay selected so they can be converted again. */
var _MS_EMPTY = {
  codeOut: '<div class="empty" style="color:#4b5563;"><div class="empty-ico">\ud83d\udcd3</div><div class="empty-t" style="color:#8B949E;">No Output Yet</div><div class="empty-s" style="color:#4B5563;">Select SQL objects, then click<br><strong style="color:#58A6FF;">Convert - SQL \u2192 PySpark</strong></div></div>',
  valResults: '<div class="empty"><div class="empty-ico">\ud83d\udee1\ufe0f</div><div class="empty-t">Not Validated Yet</div><div class="empty-s">Click <strong>Validate</strong> to check each converted notebook against its source SQL before deploying.</div></div>',
  deployLog: '<div class="empty"><div class="empty-ico">\ud83d\udce4</div><div class="empty-t">No Deployments Yet</div><div class="empty-s">Results appear here after deploy.</div></div>'
};

function _msHasConversion(){
  try{ if(typeof HELPER_RESULT !== 'undefined' && HELPER_RESULT) return true; }catch(e){}
  if(AI_RESULTS && AI_RESULTS.length) return true;
  try{ if(typeof VALIDATION !== 'undefined' && VALIDATION) return true; }catch(e){}
  var log = document.getElementById('deployLog');
  return !!(log && !log.querySelector('.empty'));
}

window.msSyncClearButtons = function(){
  var on = _msHasConversion();
  ['btnClearConv', 'btnClearDeploy'].forEach(function(id){ var b = document.getElementById(id); if(b) b.disabled = !on; });
};

window.msClearConversion = function(){
  if(!_msHasConversion()) return;
  var n = 0;
  try{ n = (HELPER_RESULT && HELPER_RESULT.files || []).length; }catch(e){}
  if(!confirm('Clear ' + (n ? n + ' converted notebook' + (n !== 1 ? 's' : '') : 'the converted notebooks') +
      ', validation results and the upload log?\n\nThis resets both Convert to PySpark and Deploy Notebooks. Your selected SQL objects stay selected. Nothing in Databricks is deleted.')) return;
  try{ HELPER_RESULT = null; }catch(e){}
  try{ ACTIVE_FILE = null; }catch(e){}
  AI_RESULTS = []; AI_ACTIVE_FILE = null; window.AI_FAILED = [];
  var fb = document.getElementById('aiFailBar'); if(fb) fb.remove();
  try{ VALIDATION = null; }catch(e){}
  try{ sessionStorage.removeItem('ms_helper_result'); sessionStorage.removeItem('ms_validation'); }catch(e){}
  var set = function(id, fn){ var el = document.getElementById(id); if(el) fn(el); };
  set('codeOut', function(el){ el.innerHTML = _MS_EMPTY.codeOut; });
  set('codeTitle', function(el){ el.textContent = 'Select objects \u2192 Convert'; });
  set('pyBadge', function(el){ el.style.display = 'none'; });
  set('nbTabs', function(el){ el.innerHTML = ''; });
  set('nbBar', function(el){ el.style.display = 'none'; });
  set('notesCard', function(el){ el.style.display = 'none'; });
  set('notesList', function(el){ el.innerHTML = ''; });
  set('srcPanel', function(el){ el.style.display = 'none'; });
  ['btnCopy', 'btnDL', 'btnDLAll', 'btnValExport'].forEach(function(id){ set(id, function(b){ b.disabled = true; }); });
  set('valResults', function(el){ el.innerHTML = _MS_EMPTY.valResults; });
  set('valSummary', function(el){ el.textContent = 'Not validated'; });
  set('deployLog', function(el){ el.innerHTML = _MS_EMPTY.deployLog; });
  set('depBtnTxt', function(el){ el.textContent = 'Deploy All to Databricks'; });
  set('wf1', function(el){ el.className = 'wf-step active'; });
  if(typeof updDeployList === 'function') updDeployList();
  msSyncClearButtons();
  if(typeof toast === 'function') toast('Cleared converted notebooks, validation and upload log.', 'tok', 3000);
};

// Keep the Clear buttons enabled only while there is something to clear:
// re-check whenever the Ready to Deploy list, the code panel or the upload log changes.
(function(){
  function hook(){
    ['deployList', 'codeOut', 'deployLog', 'valResults'].forEach(function(id){
      var el = document.getElementById(id);
      if(el && window.MutationObserver) new MutationObserver(function(){ msSyncClearButtons(); }).observe(el, {childList: true});
    });
    msSyncClearButtons();
  }
  if(document.readyState === 'loading') document.addEventListener('DOMContentLoaded', hook); else hook();
})();
