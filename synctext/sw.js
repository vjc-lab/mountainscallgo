// Minimal service worker so SyncTXT can show notifications on Android.
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));
self.addEventListener('notificationclick', e => {
  e.notification.close();
  e.waitUntil(
    self.clients.matchAll({type: 'window', includeUncontrolled: true}).then(list => {
      for (const c of list) if (c.url.includes('/synctext') && 'focus' in c) return c.focus();
      return self.clients.openWindow('/synctext/');
    })
  );
});
