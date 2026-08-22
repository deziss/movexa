import type { Variants } from "motion/react";

/**
 * The one orchestrated-entrance pattern used across every page, lifted out
 * of dashboard-view.tsx so the other views can't quietly drift to different
 * distances/durations. Pair with `useReducedMotion()` — see any view for the
 * shape:
 *
 *     const reduceMotion = useReducedMotion();
 *     <motion.div variants={containerVariants}
 *                 initial={reduceMotion ? "show" : "hidden"} animate="show">
 *       <motion.div variants={itemVariants}>…</motion.div>
 *
 * Distance and duration are deliberately small: these are operational pages
 * someone checks a dozen times a day, so the animation should read as
 * "polish," not "wait for it."
 */
export const containerVariants: Variants = {
  hidden: {},
  show: { transition: { staggerChildren: 0.06 } },
};

export const itemVariants: Variants = {
  hidden: { opacity: 0, y: 8 },
  show: { opacity: 1, y: 0, transition: { duration: 0.35, ease: [0.16, 1, 0.3, 1] } },
};
