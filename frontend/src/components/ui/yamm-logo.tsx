export function YammLogo({ size = 32 }: { size?: number }) {
  return (
    <svg width={size} height={size} viewBox="0 0 64 64" fill="none" aria-hidden="true">
      <rect x="2" y="2" width="60" height="60" rx="14" fill="#18181b" stroke="#3f3f46" strokeWidth="1.8" />
      <path d="M17 52c0-7.5 6.2-13 15-13s15 5.5 15 13v2H17v-2Z" fill="#f4f4f5" />
      <circle cx="31" cy="27" r="13.5" fill="#fafafa" />
      <path d="M27.5 14.2c-.8-3.4 2.4-5.4 4.3-3.2 1.2-2.2 4.3-1.2 3.7 1.8" fill="#fafafa" />
      <rect x="16.5" y="20.5" width="29" height="9.5" rx="2.5" fill="#18181b" stroke="#52525b" strokeWidth="1.2" />
      <rect x="18.8" y="22.3" width="10.2" height="5.9" rx="1.4" fill="#ef4444" />
      <rect x="33" y="22.3" width="10.2" height="5.9" rx="1.4" fill="#06b6d4" />
      <path d="M20.5 23.6l2.2 3.2M34.7 23.6l2.2 3.2" stroke="#ffffff" strokeOpacity="0.55" strokeWidth="1.2" strokeLinecap="round" />
      <path d="M24 33.2c0-2 3.1-3.2 7-3.2s7 1.2 7 3.2c0 2.3-3.1 4-7 4s-7-1.7-7-4Z" fill="#f59e0b" />
      <path d="M40.5 43.5h12l-1.8 11.5h-8.4l-1.8-11.5Z" fill="#ef4444" stroke="#18181b" strokeWidth="1.2" strokeLinejoin="round" />
      <path d="M44.5 43.5v11.5M48.5 43.5v11.5" stroke="#fafafa" strokeWidth="1.8" />
      <circle cx="43" cy="42" r="2.6" fill="#fef08a" />
      <circle cx="46.5" cy="40.8" r="2.8" fill="#fde047" />
      <circle cx="50" cy="42.2" r="2.5" fill="#fef08a" />
    </svg>
  )
}
