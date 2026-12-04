import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "ShardX | Distributed Search Console",
  description: "Operate, inspect, and search the ShardX distributed document index.",
};

export default function RootLayout({ children }: Readonly<{ children: React.ReactNode }>) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
