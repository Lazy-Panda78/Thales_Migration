const motionPreference = matchMedia('(prefers-reduced-motion: reduce)')
const easeOut = 'cubic-bezier(.2,.75,.25,1)'
let fadingView

function enterContent(node) {
  if (!node || motionPreference.matches || !node.animate) return
  node.animate([{ opacity: .4, translate: '0 5px' }, { opacity: 1, translate: '0 0' }], { duration: 180, easing: easeOut })
}

function clearTransition() {
  fadingView?.remove()
  fadingView = null
}

function scrollPaneTo(node, center = false) {
  if (!node || !window.pane) return
  const rect = node.getBoundingClientRect()
  const top = rect.top - pane.getBoundingClientRect().top + pane.scrollTop
  const inset = center ? Math.max(16, (pane.clientHeight - rect.height) / 2) : 16
  pane.scrollTo({ top: Math.max(0, top - inset), behavior: motionPreference.matches ? 'instant' : 'smooth' })
}

function morph(update, selector = '.wrap') {
  clearTransition()
  const before = view.querySelector(selector)
  if (!before || motionPreference.matches || !before.animate || document.hidden || $('#modal').open) {
    update()
    return
  }
  const rect = before.getBoundingClientRect()
  const frame = pane.getBoundingClientRect()
  const y = rect.top - frame.top
  update()
  if (before.isConnected || y >= pane.clientHeight || y + rect.height <= 0) return
  const layer = document.createElement('div'), surface = document.createElement('div')
  layer.className = 'outgoing'
  layer.inert = true
  layer.setAttribute('aria-hidden', 'true')
  layer.style.top = pane.scrollTop + 'px'
  surface.className = 'surface'
  Object.assign(surface.style, { top: y + 'px', left: (rect.left - frame.left) + 'px', width: rect.width + 'px', height: rect.height + 'px' })
  before.querySelectorAll('[id]').forEach(n => n.removeAttribute('id'))
  surface.append(before)
  layer.append(surface)
  pane.append(layer)
  fadingView = layer
  const start = pane.scrollTop
  const interrupt = () => { if (pane.scrollTop !== start) layer.remove() }
  pane.addEventListener('scroll', interrupt, { passive: true })
  const exit = layer.animate([{ opacity: 1 }, { opacity: 0 }], { duration: 165, easing: 'ease-in-out', fill: 'forwards' })
  const cleanup = () => {
    pane.removeEventListener('scroll', interrupt)
    layer.remove()
    if (fadingView === layer) fadingView = null
  }
  exit.onfinish = exit.oncancel = cleanup
}

function runClick(element) {
  const action = element.dataset.do
  if (!action || element.matches(':disabled') || element.closest('[inert]')) return
  const command = () => {
    const key = action === 'refresh' ? (element.closest('.runActions') ? '.runActions' : '.heading') : null
    setAction(action, element)
    if (key && !motionPreference.matches) {
      const glyph = $(key + ' [data-do="refresh"] svg')
      glyph?.animate([{ rotate: '-180deg' }, { rotate: '0deg' }], { duration: 410, easing: easeOut })
    }
  }
  if (/^(page\d+|table\d+|job\d+|ddl|findings|connections)$/.test(action)) morph(command)
  else command()
}

function toggleCheckpoints(index) {
  const rowsList = typeof bulkTableRows === 'function' ? bulkTableRows() : []
  const totalCount = rowsList.length
  const all = index === undefined
  const show = all ? expanded.size !== totalCount : !expanded.has(index)
  if (all && filter !== 'All tables') {
    filter = 'All tables'
    const box = $('.tablebox')
    if (box) box.outerHTML = table()
  }
  const ids = all ? rowsList.map((_, i) => i) : [index]
  for (const i of ids) {
    if (show) expanded.add(i)
    else expanded.delete(i)
    const row = $('#details-' + i)
    if (!row) continue
    row.inert = !show
    const btnEl = row.previousElementSibling?.querySelector('button.checkpointToggle')
    if (btnEl) btnEl.setAttribute('aria-expanded', String(show))
  }
  const toggle = $('[data-do="checkpoints"]')
  if (toggle) {
    toggle.innerHTML = ic('table', 19) + (totalCount > 0 && expanded.size === totalCount ? 'Collapse checkpoints' : 'Show checkpoints')
  }
  if (all && show) scrollPaneTo(view.querySelector('.tablebox'))
}

document.addEventListener('click', event => {
  if (motionPreference.matches) return
  const target = event.target.closest('button:not(:disabled), a, select')
  if (!target || !target.animate || target.closest('#top,aside')) return
  if (target.matches('.fold,.workflow button,.steps button,.checkpointToggle')) return
  const width = target.offsetWidth
  const amount = width > 200 ? .988 : width > 72 ? .97 : .94
  target.animate([{ scale: String(amount), opacity: .82 }, { scale: '1', opacity: 1 }], { duration: 190, easing: easeOut })
}, true)
