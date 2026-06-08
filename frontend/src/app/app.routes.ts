import { Routes } from '@angular/router';

export const routes: Routes = [
  {
    path: 'scheduled',
    loadChildren: () =>
      import('./features/scheduled/scheduled.routes').then((m) => m.scheduledRoutes),
  },
  {
    path: '',
    loadChildren: () =>
      import('./features/chat/chat.routes').then((m) => m.chatRoutes),
  },
  {
    path: '**',
    redirectTo: '',
  },
];
