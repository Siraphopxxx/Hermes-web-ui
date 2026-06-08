const ARTIFACT_DOWNLOAD_PATTERN = /https?:\/\/[^\s)\]>"']+(\/api\/artifacts\/([^/?#\s)\]>"']+)\/download)([?#][^\s)\]>"']*)?/gi;
const ARTIFACT_DOWNLOAD_PATH_PATTERN = /\/api\/artifacts\/([^/?#\s)\]>"']+)\/download/i;

export function artifactIdFromDownloadUrl(url?: string): string | undefined {
  const value = (url || '').trim();
  if (!value) {
    return undefined;
  }

  const match = value.match(ARTIFACT_DOWNLOAD_PATH_PATTERN);
  return match?.[1] ? decodeURIComponent(match[1]) : undefined;
}

export function artifactDownloadUrl(id?: string): string | undefined {
  const cleanID = (id || '').trim();
  return cleanID ? `/api/artifacts/${encodeURIComponent(cleanID)}/download` : undefined;
}

export function normalizeArtifactDownloadUrl(downloadUrl?: string, artifactID?: string): string | undefined {
  const id = (artifactID || artifactIdFromDownloadUrl(downloadUrl) || '').trim();
  if (id) {
    return artifactDownloadUrl(id);
  }

  const cleanUrl = (downloadUrl || '').trim();
  return cleanUrl || undefined;
}

export function rewriteArtifactDownloadLinks(text: string): string {
  if (!text) {
    return '';
  }

  return text.replace(ARTIFACT_DOWNLOAD_PATTERN, (_match, path: string, _id: string, suffix: string = '') => `${path}${suffix}`);
}
