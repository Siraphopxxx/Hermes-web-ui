import { Component, input, ViewEncapsulation } from '@angular/core';
import { CommonModule } from '@angular/common';
import { ChatMessage } from '../../models/chat-message.model';
import { MarkdownPipe } from '../../pipes/markdown.pipe';
import { rewriteArtifactDownloadLinks } from '../../utils/artifact-url.util';

@Component({
  selector: 'app-message-bubble',
  standalone: true,
  imports: [CommonModule, MarkdownPipe],
  templateUrl: './message-bubble.component.html',
  styleUrl: './message-bubble.component.scss',
  encapsulation: ViewEncapsulation.None, // Required for markdown styles to apply
})
export class MessageBubbleComponent {
  message = input.required<ChatMessage>();
  copied = false;

  copyToClipboard() {
    navigator.clipboard.writeText(rewriteArtifactDownloadLinks(this.message().content)).then(() => {
      this.copied = true;
      setTimeout(() => (this.copied = false), 2000);
    });
  }
}
