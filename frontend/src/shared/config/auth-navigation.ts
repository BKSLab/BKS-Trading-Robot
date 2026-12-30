export const SESSION_CHANNEL = "bks-session";

export function redirectToLogin(): void {
  window.location.replace("/login");
}

export function announceLogout(): void {
  if (typeof BroadcastChannel === "undefined") return;
  const channel = new BroadcastChannel(SESSION_CHANNEL);
  channel.postMessage("signed-out");
  channel.close();
}
