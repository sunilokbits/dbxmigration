/* System Health Check — panel header tools for the main (right) column:
   ↻ Refresh resets and reloads one panel, ✕ Close hides it (remembered),
   and a "hidden panels" bar brings closed panels back. */
(function(){
  'use strict';
  var KEY='hp.hidden';
  var $=function(id){return document.getElementById(id);};
  var call=function(name){var f=window[name];if(typeof f==='function'){try{return f.apply(null,[].slice.call(arguments,1));}catch(e){console.warn(name,e);}}};
  var REFRESH={
    hlBotCard:function(){return call('_hlSyncFromConfig');},
    jdCard:function(){if($('jdDiag')&&$('jdDiag').style.display!=='none')call('jdCloseDiag');return call('jdLoad');},
    ffCard:function(){['ffSteps','ffBrief'].forEach(function(id){if($(id))$(id).innerHTML='';});
      var f=$('ffFollow');if(f&&f.parentNode)f.parentNode.remove();return call('ffLoad',true);},
    hlMonitorCard:function(){return call('hlRefreshMonitors');},
    hlRulesCard:function(){return call('hlLoadRules');}
  };
  function hidden(){try{return JSON.parse(localStorage.getItem(KEY)||'[]');}catch(e){return [];}}
  function save(a){try{localStorage.setItem(KEY,JSON.stringify(a));}catch(e){}}
  function title(card){var t=card.querySelector('.card-title');return t?(t.childNodes[0]||t).textContent.trim():card.id;}
  function cards(){return [].slice.call(document.querySelectorAll('#pane-healer .r-col > .card[data-hp]'));}

  function apply(){
    var h=hidden();
    cards().forEach(function(c){c.style.display=h.indexOf(c.id)>=0?'none':'';});
    var bar=$('hpBar'),gone=cards().filter(function(c){return h.indexOf(c.id)>=0;});
    if(!bar)return;
    if(!gone.length){bar.style.display='none';bar.innerHTML='';return;}
    bar.style.display='';
    bar.innerHTML='<span>'+gone.length+' panel'+(gone.length>1?'s':'')+' hidden:</span>'
      +gone.map(function(c){return '<button class="hp-chip" onclick="hpShow(\''+c.id+'\')" title="Show this panel again">+ '+title(c).replace(/</g,'&lt;')+'</button>';}).join('')
      +'<button class="hp-chip hp-all" onclick="hpShow()">Show all</button>';
  }
  window.hpClose=function(id){var h=hidden();if(h.indexOf(id)<0)h.push(id);save(h);apply();};
  window.hpShow=function(id){var h=id?hidden().filter(function(x){return x!==id;}):[];save(h);apply();
    var c=id&&$(id);if(c){window.hpRefresh(id);c.scrollIntoView({behavior:'smooth',block:'start'});}};
  window.hpRefresh=function(id){
    var c=$(id),b=c&&c.querySelector('.hp-ref');if(b)b.classList.add('spin');
    var done=function(){if(b)setTimeout(function(){b.classList.remove('spin');},300);};
    var r=REFRESH[id]&&REFRESH[id]();
    if(r&&typeof r.then==='function')r.then(done,done);else setTimeout(done,600);
  };

  function init(){
    var col=document.querySelector('#pane-healer .r-col');if(!col||col.dataset.hpInit)return;
    col.dataset.hpInit='1';
    var bar=document.createElement('div');bar.id='hpBar';bar.className='hp-bar';bar.style.display='none';
    col.insertBefore(bar,col.querySelector('.card'));
    [].forEach.call(col.querySelectorAll(':scope > .card'),function(c,i){
      if(!c.id)c.id='hpCard'+i;
      var hd=c.querySelector('.card-hd');if(!hd)return;
      c.setAttribute('data-hp','1');
      var t=document.createElement('div');t.className='hp-tools';
      t.innerHTML=(REFRESH[c.id]?'<button class="hp-btn hp-ref" title="Refresh this panel" aria-label="Refresh panel" onclick="hpRefresh(\''+c.id+'\')">&#8635;</button>':'')
        +'<button class="hp-btn hp-x" title="Close this panel" aria-label="Close panel" onclick="hpClose(\''+c.id+'\')">&#10005;</button>';
      var right=[].filter.call(hd.children,function(ch){return ch.tagName==='DIV'&&/margin-left:\s*auto/.test(ch.getAttribute('style')||'');})[0];
      if(right)right.appendChild(t);else{t.classList.add('hp-auto');hd.appendChild(t);}
    });
    apply();
  }
  if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',init);else init();
})();
