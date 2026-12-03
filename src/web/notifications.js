"use strict";

(() => {
  const toastIcons = {
    success: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="m5 12.5 4.2 4.2L19 7" /></svg>',
    error: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 8v5m0 3.5h.01" /><circle cx="12" cy="12" r="9" /></svg>',
    warning: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M12 8v5m0 3.5h.01" /><path d="m10.3 4.3-7 12.1A1.8 1.8 0 0 0 4.9 19h14.2a1.8 1.8 0 0 0 1.6-2.6l-7-12.1a1.9 1.9 0 0 0-3.4 0Z" /></svg>',
    info: '<svg viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="9" /><path d="M12 11v5m0-8h.01" /></svg>'
  };

  const dialogIcons = {
    danger: '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M4 7h16M9 7V4h6v3m3 0-.8 12.2a1.8 1.8 0 0 1-1.8 1.8H8.6a1.8 1.8 0 0 1-1.8-1.8L6 7m4 4v6m4-6v6" /></svg>',
    success: toastIcons.success,
    error: toastIcons.error,
    warning: toastIcons.warning,
    info: toastIcons.info
  };

  const variantTitles = {
    success: "Berhasil",
    error: "Terjadi kesalahan",
    warning: "Perlu diperhatikan",
    info: "Informasi",
    danger: "Konfirmasi tindakan"
  };

  let activeDialog = null;
  const toastItems = [];
  const toastContainer = document.getElementById("toast-container");
  const dialogRoot = document.getElementById("dialog-root");

  const removeToast = (item) => {
    if (item.removed) {
      return;
    }
    item.removed = true;
    window.clearTimeout(item.timer);
    item.element.classList.add("toast-leaving");
    window.setTimeout(() => {
      item.element.remove();
      const index = toastItems.indexOf(item);
      if (index >= 0) {
        toastItems.splice(index, 1);
      }
    }, 190);
  };

  const pauseToast = (item) => {
    if (item.timer === null || item.removed) {
      return;
    }
    window.clearTimeout(item.timer);
    item.timer = null;
    item.remaining = Math.max(0, item.remaining - (Date.now() - item.startedAt));
  };

  const resumeToast = (item) => {
    if (item.timer !== null || item.removed || item.element.matches(":hover, :focus-within")) {
      return;
    }
    item.startedAt = Date.now();
    item.timer = window.setTimeout(() => removeToast(item), item.remaining);
  };

  const showToast = (type, message, options = {}) => {
    const safeType = toastIcons[type] ? type : "info";
    const duration = options.duration ?? (safeType === "error" ? 10000 : safeType === "warning" ? 7500 : 5200);
    const toast = document.createElement("article");
    const icon = document.createElement("span");
    const content = document.createElement("span");
    const title = document.createElement("strong");
    const description = document.createElement("span");
    const close = document.createElement("button");
    const progress = document.createElement("span");

    toast.className = `toast toast-${safeType}`;
    toast.setAttribute("role", safeType === "error" ? "alert" : "status");
    toast.style.setProperty("--toast-duration", `${duration}ms`);
    icon.className = "toast-icon";
    icon.innerHTML = toastIcons[safeType];
    content.className = "toast-content";
    title.className = "toast-title";
    title.textContent = options.title || variantTitles[safeType];
    description.className = "toast-description";
    description.textContent = String(message);
    close.className = "toast-close";
    close.type = "button";
    close.setAttribute("aria-label", "Tutup notifikasi");
    close.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true"><path d="m6 6 12 12M18 6 6 18" /></svg>';
    progress.className = "toast-progress";
    content.append(title, description);
    toast.append(icon, content, close, progress);

    const item = {
      element: toast,
      remaining: duration,
      startedAt: Date.now(),
      timer: null,
      removed: false
    };
    toastItems.push(item);
    toastContainer.appendChild(toast);
    item.timer = window.setTimeout(() => removeToast(item), duration);

    toast.addEventListener("pointerenter", () => pauseToast(item));
    toast.addEventListener("pointerleave", () => resumeToast(item));
    toast.addEventListener("focusin", () => pauseToast(item));
    toast.addEventListener("focusout", (event) => {
      if (!toast.contains(event.relatedTarget)) {
        resumeToast(item);
      }
    });
    close.addEventListener("click", () => removeToast(item));

    while (toastItems.length > 5) {
      removeToast(toastItems[0]);
    }

    return { dismiss: () => removeToast(item) };
  };

  const closeDialog = (dialog, result) => {
    if (dialog.closed) {
      return;
    }
    dialog.closed = true;
    if (dialog.backdropHandler) {
      dialogRoot.removeEventListener("click", dialog.backdropHandler);
    }
    dialogRoot.classList.add("hidden");
    dialogRoot.replaceChildren();
    document.body.classList.remove("dialog-open");

    const appShell = document.getElementById("app-shell");
    appShell.inert = false;
    appShell.removeAttribute("aria-hidden");
    activeDialog = null;

    if (dialog.returnFocus?.isConnected && dialog.returnFocus.getClientRects().length > 0) {
      dialog.returnFocus.focus({ preventScroll: true });
    }
    dialog.resolve?.(result);
  };

  const openDialog = ({
    kind = "alert",
    variant = "info",
    title,
    message,
    confirmText = "Mengerti",
    cancelText = "Batal",
    closeOnEscape = true,
    closeOnBackdrop = true
  }) => {
    if (activeDialog) {
      return null;
    }

    const safeVariant = dialogIcons[variant] ? variant : "info";
    const returnFocus = document.activeElement;
    const panel = document.createElement("section");
    const header = document.createElement("div");
    const icon = document.createElement("span");
    const titleElement = document.createElement("h2");
    const messageElement = document.createElement("p");
    const actions = document.createElement("div");
    const cancel = kind === "confirm" ? document.createElement("button") : null;
    const primary = kind === "loading" ? null : document.createElement("button");
    const dialog = { kind, returnFocus, resolve: null, closed: false, close: null };

    panel.className = `dialog-panel dialog-${kind} dialog-${safeVariant}`;
    panel.setAttribute("role", "dialog");
    panel.setAttribute("aria-modal", "true");
    panel.setAttribute("aria-labelledby", "dialog-title");
    panel.setAttribute("aria-describedby", "dialog-message");
    panel.tabIndex = -1;

    header.className = "dialog-header";
    icon.className = `dialog-icon dialog-icon-${safeVariant}`;
    icon.innerHTML = kind === "loading"
      ? '<span class="dialog-spinner" aria-hidden="true"></span>'
      : dialogIcons[safeVariant];
    titleElement.className = "dialog-title";
    titleElement.id = "dialog-title";
    titleElement.textContent = title || variantTitles[safeVariant];
    header.append(icon, titleElement);

    messageElement.className = "dialog-message";
    messageElement.id = "dialog-message";
    messageElement.textContent = String(message || "");
    panel.append(header, messageElement);

    if (kind === "confirm") {
      cancel.className = "btn btn-secondary dialog-cancel";
      cancel.type = "button";
      cancel.textContent = cancelText;
      cancel.addEventListener("click", () => closeDialog(dialog, false));
      actions.appendChild(cancel);
    }

    if (primary) {
      primary.className = `btn ${safeVariant === "danger" ? "btn-danger" : "btn-primary"} dialog-confirm`;
      primary.type = "button";
      primary.textContent = confirmText;
      primary.addEventListener("click", () => closeDialog(dialog, true));
      actions.appendChild(primary);
    }

    if (kind !== "loading") {
      actions.className = "dialog-actions";
      panel.appendChild(actions);
    } else {
      panel.setAttribute("aria-busy", "true");
    }

    dialog.close = (result = false) => closeDialog(dialog, result);
    dialogRoot.className = "dialog-root";
    dialogRoot.appendChild(panel);
    document.body.classList.add("dialog-open");
    const appShell = document.getElementById("app-shell");
    appShell.inert = true;
    appShell.setAttribute("aria-hidden", "true");
    activeDialog = dialog;

    return new Promise((resolve) => {
      dialog.resolve = resolve;
      panel.addEventListener("keydown", (event) => {
        if (event.key === "Escape") {
          if (closeOnEscape && kind !== "loading") {
            event.preventDefault();
            closeDialog(dialog, false);
          }
          return;
        }

        if (event.key === "Enter" && primary && event.target === panel) {
          event.preventDefault();
          primary.click();
          return;
        }

        if (event.key === "Tab") {
          const focusable = [...panel.querySelectorAll('button:not(:disabled), [href], input:not(:disabled), select:not(:disabled), textarea:not(:disabled), [tabindex]:not([tabindex="-1"])')];
          if (focusable.length === 0) {
            event.preventDefault();
            panel.focus();
          } else if (event.shiftKey && document.activeElement === focusable[0]) {
            event.preventDefault();
            focusable[focusable.length - 1].focus();
          } else if (!event.shiftKey && document.activeElement === focusable[focusable.length - 1]) {
            event.preventDefault();
            focusable[0].focus();
          }
        }
      });

      dialog.backdropHandler = (event) => {
        if (event.target === dialogRoot && closeOnBackdrop && kind !== "loading") {
          closeDialog(dialog, false);
        }
      };
      dialogRoot.addEventListener("click", dialog.backdropHandler);

      window.requestAnimationFrame(() => {
        if (kind === "loading") {
          panel.focus({ preventScroll: true });
        } else if (cancel) {
          cancel.focus({ preventScroll: true });
        } else {
          primary.focus({ preventScroll: true });
        }
      });
    });
  };

  const confirm = (options) => {
    const result = openDialog({ ...options, kind: "confirm", closeOnEscape: true, closeOnBackdrop: true });
    return result || Promise.resolve(false);
  };

  const alert = (options) => {
    const result = openDialog({ ...options, kind: "alert", closeOnEscape: true, closeOnBackdrop: true });
    return result || Promise.resolve(false);
  };

  const loading = (options) => {
    const result = openDialog({ ...options, kind: "loading", closeOnEscape: false, closeOnBackdrop: false });
    return {
      close: () => {
        if (activeDialog?.kind === "loading") {
          activeDialog.close(true);
        }
      },
      ready: result || Promise.resolve(false)
    };
  };

  window.DFSXNotifications = {
    toast: {
      success: (message, options) => showToast("success", message, options),
      error: (message, options) => showToast("error", message, options),
      warning: (message, options) => showToast("warning", message, options),
      info: (message, options) => showToast("info", message, options)
    },
    confirm,
    alert,
    loading
  };
})();
