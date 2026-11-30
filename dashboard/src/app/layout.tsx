import type { Metadata } from "next";
import type { ReactNode } from "react";
import "./globals.css";

export const metadata: Metadata = {
  title: "WeatherStream — T+2h Analytics",
  description:
    "Evidence-first analytics for the frozen 168-hour T+2h LIVE_PROSPECTIVE weather study.",
  applicationName: "WeatherStream Analytics",
};

export default function RootLayout({ children }: Readonly<{ children: ReactNode }>) {
  return (
    <html lang="vi">
      <body>{children}</body>
    </html>
  );
}
