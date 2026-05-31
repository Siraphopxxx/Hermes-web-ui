import { Injectable } from '@angular/core';
import { Marked } from 'marked';
import { markedHighlight } from 'marked-highlight';
import DOMPurify from 'dompurify';
import hljs from 'highlight.js';
import { rewriteArtifactDownloadLinks } from '../utils/artifact-url.util';

@Injectable({ providedIn: 'root' })
export class MarkdownService {
  private markedInstance: Marked;

  constructor() {
    this.markedInstance = new Marked(
      markedHighlight({
        emptyLangClass: 'hljs',
        langPrefix: 'hljs language-',
        highlight(code: string, lang: string) {
          const language = hljs.getLanguage(lang) ? lang : 'plaintext';
          return hljs.highlight(code, { language }).value;
        }
      })
    );
  }

  parse(markdown: string): string {
    if (!markdown) return '';
    const rawHtml = this.markedInstance.parse(markdown, { breaks: true, gfm: true }) as string;
    // Sanitize to prevent XSS attacks
    return rewriteArtifactDownloadLinks(DOMPurify.sanitize(rawHtml));
  }
}
