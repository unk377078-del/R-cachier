const { contextBridge, ipcRenderer } = require('electron');

contextBridge.exposeInMainWorld('electronAPI', {
  readDatabase: () => ipcRenderer.invoke('database:read'),
  writeDatabase: (snapshot) => ipcRenderer.invoke('database:write', snapshot),
  openDatabaseFolder: () => ipcRenderer.invoke('database:open-folder'),
  chooseDatabaseFolder: () => ipcRenderer.invoke('database:choose-folder'),
  listPrinters: () => ipcRenderer.invoke('printers:list'),
  silentPrint: (options) => ipcRenderer.invoke('printer:print', options),
  openDrawer: (options) => ipcRenderer.invoke('printer:open-drawer', options),
  simulatePrint: (options) => ipcRenderer.invoke('printer:simulate', options),
  syncConfig: () => ipcRenderer.invoke('sync:config'),
  syncApply: (patch) => ipcRenderer.invoke('sync:apply', patch),
  syncDiscover: () => ipcRenderer.invoke('sync:discover'),
  firewallStatus: () => ipcRenderer.invoke('firewall:status'),
  firewallOpen: () => ipcRenderer.invoke('firewall:open')
});
