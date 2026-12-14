# z-strawberries icon: the strawberry is a queue. Slots, jobs moving to the head (crown).
RT, RB = '#F04A5D', '#D42F47'
SEED, PALE, INCOMING = '#FFF1E0', '#F7B3BC', '#E8465B'
LEAF, LEAF_D, STEM = '#3DB36B', '#2E9A57', '#23804A'
BODY = ('M256 466 C168 434 88 342 92 248 C95 186 148 154 210 163 '
        'C232 166 245 172 256 172 C267 172 280 166 302 163 C364 154 417 186 420 248 '
        'C424 342 344 434 256 466 Z')
LEAVES = f'''<path fill="{LEAF_D}" d="M256 176 C226 186 186 184 160 160 C194 146 230 150 256 176 Z"/>
    <path fill="{LEAF_D}" d="M256 176 C286 186 326 184 352 160 C318 146 282 150 256 176 Z"/>
    <path fill="{LEAF}" d="M256 178 C232 160 214 132 214 104 C240 116 256 142 256 178 Z"/>
    <path fill="{LEAF}" d="M256 178 C280 160 298 132 298 104 C272 116 256 142 256 178 Z"/>
    <rect x="249" y="104" width="14" height="44" rx="7" fill="{STEM}"/>'''
Y = 256                       # vertical center of the lane
GAPS = (178, 242, 306)        # slot separators (transparent cuts)
def job(x, c, s=38): return f'<rect x="{x-s/2:g}" y="{Y-s/2:g}" width="{s}" height="{s}" rx="10" fill="{c}"/>'
cuts = ''.join(f'<rect x="{x-4}" y="0" width="8" height="512" fill="black"/>' for x in GAPS)
print(f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512" width="512" height="512">
  <title>z-strawberries</title>
  <defs>
    <linearGradient id="berry" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0" stop-color="{RT}"/>
      <stop offset="1" stop-color="{RB}"/>
    </linearGradient>
    <mask id="slots" maskUnits="userSpaceOnUse" x="0" y="0" width="512" height="512">
      <rect width="512" height="512" fill="white"/>
      {cuts}
    </mask>
  </defs>
  <g transform="translate(256 256) scale(0.9) translate(-245 -256)">
  <!-- the berry lies down: tip = tail of the queue, crown = head -->
  <g mask="url(#slots)">
    <g transform="translate(0 -58) rotate(90 256 314)">
      <path fill="url(#berry)" d="{BODY}"/>
    </g>
  </g>
  <!-- jobs waiting in the slots, nearest the head first -->
  {job(342, SEED)}
  {job(274, SEED)}
  {job(210, PALE, 28)}
  <g transform="translate(0 -58) rotate(90 256 314)">
    {LEAVES}
  </g>
  <!-- a new job arriving at the tail -->
  {job(62, INCOMING, 26)}
  {job(28, PALE, 16)}
  </g>
</svg>''')
