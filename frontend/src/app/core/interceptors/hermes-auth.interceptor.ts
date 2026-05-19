import { HttpInterceptorFn } from '@angular/common/http';

export const HERMES_ADMIN_TOKEN_KEY = 'hermes.adminToken';

export const hermesAuthInterceptor: HttpInterceptorFn = (request, next) => {
  const token = typeof localStorage === 'undefined' ? '' : localStorage.getItem(HERMES_ADMIN_TOKEN_KEY);
  if (!token) {
    return next(request);
  }

  return next(request.clone({
    setHeaders: {
      'X-Hermes-Admin-Token': token,
    },
  }));
};

export function hermesFetchHeaders(base?: HeadersInit): HeadersInit {
  const headers = new Headers(base);
  const token = typeof localStorage === 'undefined' ? '' : localStorage.getItem(HERMES_ADMIN_TOKEN_KEY);
  if (token) {
    headers.set('X-Hermes-Admin-Token', token);
  }
  return headers;
}
