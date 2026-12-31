import type { Icon } from "./features";

const FILL: Record<Icon, string> = {
  plane: "#0b5c8a",
  "plane-old": "#8b98a3",
  "plane-alert": "#c4231a",
  "plane-selected": "#ffb224",
};

const SIZE = 52; // drawn at twice the shown size, for sharp screens

/** A simple aircraft seen from above, nose up (track 0 is north). */
export function drawIcon(icon: Icon): ImageData {
  const canvas = document.createElement("canvas");
  canvas.width = canvas.height = SIZE;
  const c = canvas.getContext("2d");
  if (!c) throw new Error("this browser cannot draw the aircraft icons");
  c.translate(SIZE / 2, SIZE / 2);
  c.beginPath();
  const half: [number, number][] = [
    [0, -22], [3, -17], [3.5, -7], [21, 5], [21, 9], [3.5, 4], [2.5, 14], [8, 19], [8, 22], [0, 20],
  ];
  half.forEach(([x, y]) => c.lineTo(x, y));
  [...half].reverse().forEach(([x, y]) => c.lineTo(-x, y));
  c.closePath();
  c.lineJoin = "round";
  c.lineWidth = 4;
  c.strokeStyle = icon === "plane-selected" ? "#12324a" : "#ffffff";
  c.stroke();
  c.fillStyle = FILL[icon];
  c.fill();
  return c.getImageData(0, 0, SIZE, SIZE);
}

export const ICONS = Object.keys(FILL) as Icon[];
