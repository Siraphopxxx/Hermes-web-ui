import { Injectable, signal } from '@angular/core';

@Injectable({ providedIn: 'root' })
export class ThemeService {
  private readonly darkMode = signal(true);

  readonly isDarkMode = this.darkMode.asReadonly();

  constructor() {
    const saved = localStorage.getItem('theme');
    if (saved) {
      this.darkMode.set(saved === 'dark');
    }
    this.applyTheme();
  }

  toggle(): void {
    this.darkMode.update((v) => !v);
    this.applyTheme();
    localStorage.setItem('theme', this.darkMode() ? 'dark' : 'light');
  }

  private applyTheme(): void {
    const body = document.body;
    const html = document.documentElement;
    if (this.darkMode()) {
      html.classList.add('dark-theme');
      html.classList.remove('light-theme');
      body.classList.add('dark-theme');
      body.classList.remove('light-theme');
    } else {
      html.classList.add('light-theme');
      html.classList.remove('dark-theme');
      body.classList.add('light-theme');
      body.classList.remove('dark-theme');
    }
  }
}
