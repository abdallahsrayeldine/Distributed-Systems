// Sets the colour theme before the page paints (loaded in <head>, no module, no inline code
// because the Content-Security-Policy forbids inline scripts).
(function () {
  var saved = null;
  try { saved = localStorage.getItem('bidraft.theme'); } catch (e) { /* storage blocked */ }
  var dark = !window.matchMedia || window.matchMedia('(prefers-color-scheme: dark)').matches;
  document.documentElement.dataset.theme = saved || (dark ? 'dark' : 'light');
})();
