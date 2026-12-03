"use strict";

(() => {
  const scrollbars = new Map();
  const observedElements = new Set();
  let layer;
  let mutationObserver;
  let resizeObserver;
  let animationFrame = 0;
  let nextElementId = 1;

  const getScrollElement = (element) =>
    element === document.scrollingElement ? document.documentElement : element;

  const getScrollPosition = (element, axis) => {
    if (element === document.scrollingElement) {
      return axis === "vertical" ? window.scrollY : window.scrollX;
    }
    return axis === "vertical" ? element.scrollTop : element.scrollLeft;
  };

  const setScrollPosition = (element, axis, value) => {
    if (element === document.scrollingElement) {
      window.scrollTo(
        axis === "horizontal" ? value : window.scrollX,
        axis === "vertical" ? value : window.scrollY
      );
      return;
    }

    if (axis === "vertical") {
      element.scrollTop = value;
    } else {
      element.scrollLeft = value;
    }
  };

  const requestUpdate = () => {
    if (animationFrame) {
      return;
    }
    animationFrame = window.requestAnimationFrame(() => {
      animationFrame = 0;
      updateAll();
    });
  };

  const setActive = (bar) => {
    bar.track.classList.add("is-active");
    window.clearTimeout(bar.deactivateTimer);
    bar.deactivateTimer = window.setTimeout(() => {
      bar.track.classList.remove("is-active");
    }, 900);
  };

  const createBar = (element, axis) => {
    const track = document.createElement("div");
    const thumb = document.createElement("div");
    const container = getScrollElement(element);
    const containerId = container.id || `overlay-scroll-container-${nextElementId++}`;

    if (!container.id) {
      container.id = containerId;
    }

    track.className = `overlay-scrollbar overlay-scrollbar--${axis}`;
    thumb.className = "overlay-scrollbar-thumb";
    thumb.setAttribute("role", "scrollbar");
    thumb.setAttribute("aria-controls", containerId);
    thumb.setAttribute("aria-orientation", axis);
    thumb.setAttribute("aria-label", `${axis === "vertical" ? "Vertikal" : "Horizontal"} scrollbar`);
    thumb.setAttribute("aria-valuemin", "0");
    thumb.setAttribute("aria-valuenow", "0");
    thumb.setAttribute("aria-valuemax", "100");
    thumb.tabIndex = 0;
    track.appendChild(thumb);
    layer.appendChild(track);

    const bar = {
      element,
      axis,
      track,
      thumb,
      trackStart: 0,
      trackLength: 0,
      thumbLength: 0,
      scrollRange: 0,
      dragStartPointer: 0,
      dragStartScroll: 0,
      deactivateTimer: 0
    };

    thumb.addEventListener("pointerdown", (event) => {
      if (event.button !== 0) {
        return;
      }

      updateBar(bar);
      if (bar.scrollRange <= 0 || bar.trackLength <= bar.thumbLength) {
        return;
      }

      event.preventDefault();
      event.stopPropagation();
      bar.dragStartPointer = axis === "vertical" ? event.clientY : event.clientX;
      bar.dragStartScroll = getScrollPosition(element, axis);
      thumb.setPointerCapture(event.pointerId);
      track.classList.add("is-dragging", "is-active");
    });

    thumb.addEventListener("pointermove", (event) => {
      if (!track.classList.contains("is-dragging")) {
        return;
      }

      const pointerPosition = axis === "vertical" ? event.clientY : event.clientX;
      const pointerDelta = pointerPosition - bar.dragStartPointer;
      const scrollableTrackLength = bar.trackLength - bar.thumbLength;
      const scrollDelta = (pointerDelta / scrollableTrackLength) * bar.scrollRange;
      setScrollPosition(element, axis, bar.dragStartScroll + scrollDelta);
      setActive(bar);
      requestUpdate();
    });

    const endDrag = () => {
      track.classList.remove("is-dragging");
      setActive(bar);
    };
    thumb.addEventListener("pointerup", endDrag);
    thumb.addEventListener("pointercancel", endDrag);

    thumb.addEventListener("keydown", (event) => {
      const position = getScrollPosition(element, axis);
      const viewportLength = axis === "vertical" ? element.clientHeight : element.clientWidth;
      let nextPosition = position;

      if (event.key === "Home") {
        nextPosition = 0;
      } else if (event.key === "End") {
        nextPosition = bar.scrollRange;
      } else if (event.key === "PageUp") {
        nextPosition -= viewportLength * 0.9;
      } else if (event.key === "PageDown") {
        nextPosition += viewportLength * 0.9;
      } else if ((axis === "vertical" && event.key === "ArrowUp") || (axis === "horizontal" && event.key === "ArrowLeft")) {
        nextPosition -= 40;
      } else if ((axis === "vertical" && event.key === "ArrowDown") || (axis === "horizontal" && event.key === "ArrowRight")) {
        nextPosition += 40;
      } else {
        return;
      }

      event.preventDefault();
      setScrollPosition(element, axis, nextPosition);
      setActive(bar);
      requestUpdate();
    });

    return bar;
  };

  const intersects = (first, second) => ({
    top: Math.max(first.top, second.top),
    right: Math.min(first.right, second.right),
    bottom: Math.min(first.bottom, second.bottom),
    left: Math.max(first.left, second.left)
  });

  const getVisibleRect = (element, rect) => {
    let visible = intersects(rect, { top: 0, right: window.innerWidth, bottom: window.innerHeight, left: 0 });

    for (let ancestor = element.parentElement; ancestor && ancestor !== document.body; ancestor = ancestor.parentElement) {
      const style = window.getComputedStyle(ancestor);
      if (style.overflowX !== "visible" || style.overflowY !== "visible") {
        visible = intersects(visible, ancestor.getBoundingClientRect());
      }
    }

    return visible;
  };

  const updateBar = (bar) => {
    const { element, axis, track, thumb } = bar;
    const isRoot = element === document.scrollingElement;
    const scrollLength = axis === "vertical" ? element.scrollHeight : element.scrollWidth;
    const viewportLength = axis === "vertical" ? element.clientHeight : element.clientWidth;
    const scrollRange = Math.max(0, scrollLength - viewportLength);

    bar.scrollRange = scrollRange;
    if (scrollRange < 1 || viewportLength < 1) {
      track.style.display = "none";
      return;
    }

    const rect = isRoot
      ? { top: 0, left: 0, right: window.innerWidth, bottom: window.innerHeight }
      : element.getBoundingClientRect();
    const visibleRect = isRoot ? rect : getVisibleRect(element, rect);
    const contentTop = isRoot ? 0 : rect.top + element.clientTop;
    const contentLeft = isRoot ? 0 : rect.left + element.clientLeft;
    const contentWidth = isRoot ? window.innerWidth : element.clientWidth;
    const contentHeight = isRoot ? window.innerHeight : element.clientHeight;

    let trackLength;
    let trackStart;
    let crossPosition;
    if (axis === "vertical") {
      trackLength = contentHeight;
      trackStart = contentTop;
      crossPosition = contentLeft + contentWidth - 12;
      track.style.left = `${crossPosition}px`;
      track.style.top = `${trackStart}px`;
      track.style.height = `${trackLength}px`;
    } else {
      trackLength = contentWidth;
      trackStart = contentLeft;
      crossPosition = contentTop + contentHeight - 12;
      track.style.left = `${trackStart}px`;
      track.style.top = `${crossPosition}px`;
      track.style.width = `${trackLength}px`;
    }

    const visibleStart = axis === "vertical" ? visibleRect.top : visibleRect.left;
    const visibleEnd = axis === "vertical" ? visibleRect.bottom : visibleRect.right;
    const clippingStart = Math.max(0, visibleStart - trackStart);
    const clippingEnd = Math.max(0, trackStart + trackLength - visibleEnd);
    track.style.clipPath = axis === "vertical"
      ? `inset(${clippingStart}px 0 ${clippingEnd}px 0)`
      : `inset(0 ${clippingEnd}px 0 ${clippingStart}px)`;

    const thumbLength = Math.min(trackLength, Math.max(26, (viewportLength / scrollLength) * trackLength));
    const thumbTravel = Math.max(0, trackLength - thumbLength);
    const scrollPosition = Math.max(0, Math.min(scrollRange, getScrollPosition(element, axis)));
    const thumbOffset = scrollRange > 0 ? (scrollPosition / scrollRange) * thumbTravel : 0;

    bar.trackLength = trackLength;
    bar.trackStart = trackStart;
    bar.thumbLength = thumbLength;
    thumb.style.width = axis === "vertical" ? "6px" : `${thumbLength}px`;
    thumb.style.height = axis === "vertical" ? `${thumbLength}px` : "6px";
    if (axis === "vertical") {
      thumb.style.transform = `translateY(${thumbOffset}px)`;
    } else {
      thumb.style.transform = `translateX(${thumbOffset}px)`;
    }

    thumb.setAttribute("aria-valuemax", String(Math.round(scrollRange)));
    thumb.setAttribute("aria-valuenow", String(Math.round(scrollPosition)));
    track.style.display = "block";
  };

  const isScrollable = (element, axis) => {
    const style = window.getComputedStyle(element);
    const overflow = axis === "vertical" ? style.overflowY : style.overflowX;
    const size = axis === "vertical" ? element.scrollHeight - element.clientHeight : element.scrollWidth - element.clientWidth;
    const isViewport = element === document.scrollingElement;
    return (isViewport || ["auto", "scroll", "hidden"].includes(overflow)) && size > 1;
  };

  const updateAll = () => {
    const root = document.scrollingElement;
    const activeElements = [...new Set([root, ...document.querySelectorAll("*")])].filter((element) =>
      element && element !== document.body && !element.closest(".overlay-scrollbar-layer")
    );
    const activeSet = new Set(activeElements);

    for (const element of observedElements) {
      if (!activeSet.has(element)) {
        resizeObserver.unobserve(element);
        observedElements.delete(element);
      }
    }

    for (const element of activeElements) {
      if (!observedElements.has(element)) {
        resizeObserver.observe(element);
        observedElements.add(element);
      }

      let bars = scrollbars.get(element);
      if (!bars) {
        bars = { vertical: null, horizontal: null };
        scrollbars.set(element, bars);
      }

      for (const axis of ["vertical", "horizontal"]) {
        if (isScrollable(element, axis) && !bars[axis]) {
          bars[axis] = createBar(element, axis);
        }
        if (bars[axis]) {
          updateBar(bars[axis]);
        }
      }
    }
  };

  const initialize = () => {
    layer = document.createElement("div");
    layer.className = "overlay-scrollbar-layer";
    layer.setAttribute("aria-label", "Overlay scrollbars");
    document.body.appendChild(layer);

    resizeObserver = new ResizeObserver(requestUpdate);
    mutationObserver = new MutationObserver((records) => {
      if (records.some((record) => !record.target.closest?.(".overlay-scrollbar-layer"))) {
        requestUpdate();
      }
    });
    mutationObserver.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["class", "hidden", "style"],
      childList: true,
      characterData: true,
      subtree: true
    });

    document.addEventListener("scroll", requestUpdate, true);
    window.addEventListener("resize", requestUpdate, { passive: true });
    window.addEventListener("orientationchange", requestUpdate, { passive: true });
    updateAll();
  };

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initialize, { once: true });
  } else {
    initialize();
  }
})();
