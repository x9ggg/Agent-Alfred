/** @typedef {{key:string,selection:[number|null,number|null]|null}} Focus */

/** Preserve one settings control across redraw/temporary disable, until new intent.
 * @param {HTMLElement} root
 */
export function settingsFocus(root) {
  /** @type {Focus|null} */ let pending=null;
  let restoring=false;
  const events=['focusin','pointerdown','keydown','wheel','touchstart'];
  const retire=()=>{if(!restoring)pending=null;};
  for(const kind of events)document.addEventListener(kind,retire,{capture:true,passive:true});
  return {
    capture() {
      const active=document.activeElement;
      if(active instanceof HTMLElement && root.contains(active) && active.dataset.focusKey) {
        pending={key:active.dataset.focusKey,selection:active instanceof HTMLInputElement?[active.selectionStart,active.selectionEnd]:null};
      } else if(active!==document.body)pending=null;
      return pending;
    },
    /** @param {Focus|null} request @param {HTMLElement|null} [fallback] */
    restore(request, fallback=null) {
      if(!request || request!==pending || !root.isConnected || document.activeElement!==document.body)return;
      const captured=[...root.querySelectorAll('[data-focus-key]')].find(element=>element instanceof HTMLElement && element.dataset.focusKey===request.key);
      if(!(captured instanceof HTMLElement) || root.closest('[inert]') || !captured.getClientRects().length){pending=null;return;}
      // Native disabled buttons cannot receive focus. Keep this exact identity
      // only while there has been no new keyboard, pointer or focus intent.
      // A permanently disabled submitted action may hand its still-owned
      // focus to the completed result instead of waiting for another submit.
      const target=captured.matches(':disabled')?fallback:captured;
      if(!target || !root.contains(target) || !target.getClientRects().length)return;
      pending=null;restoring=true;
      try {
        target.focus({preventScroll:true});
        if(request.selection && target instanceof HTMLInputElement)target.setSelectionRange(...request.selection);
      } finally {restoring=false;}
    },
    close(){pending=null;for(const kind of events)document.removeEventListener(kind,retire,true);},
  };
}
