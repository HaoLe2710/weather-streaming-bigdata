import type { Metadata } from "next";
import type { ReactNode } from "react";
import "./globals.css";

export const metadata: Metadata = {
  title: "WeatherStream — Dự báo thời tiết T+2h",
  description:
    "Khám phá dự báo nhiệt độ T+2h, cohort đánh giá lịch sử 168 giờ và tình trạng dữ liệu tại 63 địa điểm ở Việt Nam.",
  applicationName: "WeatherStream",
};

export default function RootLayout({ children }: Readonly<{ children: ReactNode }>) {
  return (
    <html lang="vi">
      <body>{children}</body>
    </html>
  );
}
