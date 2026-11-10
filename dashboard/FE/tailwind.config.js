/** @type {import('tailwindcss').Config} */
export default {
  content: [
    "./index.html",
    "./src/**/*.{js,ts,jsx,tsx}",
  ],
  theme: {
    extend: {
      colors: {
        figma: {
          primary: '#000000',
          onPrimary: '#ffffff',
          ink: '#000000',
          canvas: '#ffffff',
          inverseCanvas: '#000000',
          inverseInk: '#ffffff',
          onInverseSoft: 'rgba(255,255,255,0.16)',
          hairline: '#e6e6e6',
          hairlineSoft: '#f1f1f1',
          surfaceSoft: '#f7f7f5',

          blockLime: '#dceeb1',
          blockLilac: '#c5b0f4',
          blockCream: '#f4ecd6',
          blockPink: '#efd4d4',
          blockMint: '#c8e6cd',
          blockCoral: '#f3c9b6',
          blockNavy: '#1f1d3d',

          accentMagenta: '#ff3d8b',
          success: '#1ea64a',
          scrim: 'rgba(0,0,0,0.6)',
        }
      },
      fontFamily: {
        sans: ['Inter', 'figmaSans Fallback', 'SF Pro Display', 'system-ui', 'sans-serif'],
        mono: ['"JetBrains Mono"', 'figmaMono Fallback', '"SF Mono"', 'menlo', 'monospace'],
      },
      fontSize: {
        'display-lg': ['64px', { lineHeight: '1.10', letterSpacing: '-0.96px', fontWeight: '340' }],
        'headline': ['26px', { lineHeight: '1.35', letterSpacing: '-0.26px', fontWeight: '540' }],
        'subhead': ['26px', { lineHeight: '1.35', letterSpacing: '-0.26px', fontWeight: '340' }],
        'card-title': ['20px', { lineHeight: '1.35', letterSpacing: '0', fontWeight: '700' }],
        'body-lg': ['16px', { lineHeight: '1.40', letterSpacing: '-0.14px', fontWeight: '330' }],
        'body': ['14px', { lineHeight: '1.45', letterSpacing: '-0.1px', fontWeight: '400' }],
        'body-sm': ['13px', { lineHeight: '1.45', letterSpacing: '-0.1px', fontWeight: '400' }],
        'eyebrow': ['12px', { lineHeight: '1.30', letterSpacing: '0.54px', fontWeight: '500' }],
        'caption': ['11px', { lineHeight: '1.20', letterSpacing: '0.6px', fontWeight: '500' }],
      },
      borderRadius: {
        xs: '2px',
        sm: '6px',
        md: '8px',
        lg: '24px',
        xl: '32px',
        pill: '50px',
      },
      spacing: {
        hair: '1px',
        xxs: '4px',
        xxl: '48px',
        section: '96px',
      },
      boxShadow: {
        'elev-1': 'none',
        'elev-2': '0 4px 16px rgba(0,0,0,0.06)',
        'elev-3': '0 12px 32px rgba(0,0,0,0.18)',
      }
    },
  },
  plugins: [],
}
