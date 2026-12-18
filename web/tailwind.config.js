/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      fontFamily: {
        sans: [
          '"IBM Plex Sans"',
          '"Inter"',
          "ui-sans-serif",
          "system-ui",
          "-apple-system",
          "BlinkMacSystemFont",
          '"Segoe UI"',
          "Roboto",
          "sans-serif",
        ],
        mono: [
          '"IBM Plex Mono"',
          '"JetBrains Mono"',
          "ui-monospace",
          "SFMono-Regular",
          "Menlo",
          "Monaco",
          "Consolas",
          "monospace",
        ],
      },
      colors: {
        obsidian: {
          950: "#081221",
          900: "#0d1b2e",
          800: "#152842",
          700: "#1f3a5f",
        },
        iri: {
          50: "#eef8fd",
          100: "#d8effb",
          200: "#b5dff6",
          600: "#0270a8",
          700: "#055987",
        },
      },
      boxShadow: {
        panel: "0 1px 2px rgba(13, 27, 46, 0.05), 0 4px 14px rgba(13, 27, 46, 0.04)",
        "panel-hover":
          "0 2px 6px rgba(13, 27, 46, 0.08), 0 10px 24px rgba(13, 27, 46, 0.06)",
      },
    },
  },
  plugins: [],
};
