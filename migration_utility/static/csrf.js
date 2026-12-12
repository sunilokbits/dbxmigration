/* CSRF guard (client side).
 * Adds the X-Requested-With header to every same-origin fetch / XHR. The
 * server rejects API writes without it: a cross-site page can't set custom
 * headers on a request to this app without a CORS preflight, which the app
 * never allows. Loaded first so every later script's requests carry it. */
(function(){
  var HDR = 'X-Requested-With', VAL = 'MigrationStudio';
  function sameOrigin(url){
    try { return new URL(url, window.location.href).origin === window.location.origin; }
    catch(e){ return true; }
  }
  if (window.fetch) {
    var _fetch = window.fetch;
    window.fetch = function(input, init){
      var url = (typeof input === 'string' || input instanceof URL) ? String(input) : (input && input.url) || '';
      if (sameOrigin(url)) {
        init = init || {};
        var h = new Headers(init.headers || (input instanceof Request ? input.headers : undefined));
        if (!h.has(HDR)) h.set(HDR, VAL);
        init.headers = h;
      }
      return _fetch.call(this, input, init);
    };
  }
  var _open = XMLHttpRequest.prototype.open, _send = XMLHttpRequest.prototype.send;
  XMLHttpRequest.prototype.open = function(method, url){
    this.__msSame = sameOrigin(url);
    return _open.apply(this, arguments);
  };
  XMLHttpRequest.prototype.send = function(){
    if (this.__msSame) { try { this.setRequestHeader(HDR, VAL); } catch(e){} }
    return _send.apply(this, arguments);
  };
})();
