import { Modal, TextInput } from "@mantine/core";
import {
  Languages,
  LayoutDashboard,
  MessagesSquare,
  Monitor,
  Moon,
  Pause,
  Play,
  Plus,
  RefreshCw,
  Search,
  Server,
  Sun,
} from "lucide-react";
import { type ReactNode, useEffect, useMemo, useState } from "react";
import { useTranslation } from "./i18n";
import type { NodeRecord } from "./types";
import { StatusBadge } from "./ui";

interface CommandEntry {
  id: string;
  group: "nav" | "nodes" | "actions";
  title: string;
  subtitle?: string;
  keywords: string;
  icon: ReactNode;
  badge?: ReactNode;
  run: () => void;
}

export function CommandPalette({
  opened,
  onClose,
  nodes,
  paused,
  onNavigate,
  onSelectNode,
  onAddNode,
  onRefresh,
  onTogglePaused,
  onSetColorScheme,
}: {
  opened: boolean;
  onClose: () => void;
  nodes: NodeRecord[];
  paused: boolean;
  onNavigate: (view: "overview" | "upstreams" | "logs") => void;
  onSelectNode: (nodeId: string) => void;
  onAddNode: () => void;
  onRefresh: () => void;
  onTogglePaused: () => void;
  onSetColorScheme: (scheme: "dark" | "light" | "auto") => void;
}) {
  const { t, locale, setLocale } = useTranslation();
  const [query, setQuery] = useState("");
  const [activeIndex, setActiveIndex] = useState(0);

  useEffect(() => {
    if (opened) {
      setQuery("");
      setActiveIndex(0);
    }
  }, [opened]);

  const commands = useMemo<CommandEntry[]>(() => {
    const navItems: CommandEntry[] = [
      {
        id: "nav-overview",
        group: "nav",
        title: t("nav.overview"),
        subtitle: "/admin/",
        keywords: "overview dashboard fleet metrics home 总览 首页",
        icon: <LayoutDashboard size={15} />,
        run: () => onNavigate("overview"),
      },
      {
        id: "nav-upstreams",
        group: "nav",
        title: t("nav.upstreams"),
        subtitle: "/admin/upstreams",
        keywords: "upstreams nodes servers cluster 上游 节点",
        icon: <Server size={15} />,
        run: () => onNavigate("upstreams"),
      },
      {
        id: "nav-logs",
        group: "nav",
        title: t("nav.logs"),
        subtitle: "/admin/logs",
        keywords: "session logs requests traces prompts 会话 日志",
        icon: <MessagesSquare size={15} />,
        run: () => onNavigate("logs"),
      },
    ];

    const nodeItems: CommandEntry[] = nodes.map((node) => ({
      id: `node-${node.config.id}`,
      group: "nodes",
      title: node.config.id,
      subtitle: node.config.base_url,
      keywords: [
        node.config.id,
        node.config.base_url,
        ...Object.keys(node.config.models),
        ...Object.values(node.config.models),
      ].join(" "),
      icon: <Server size={15} />,
      badge: <StatusBadge value={node.admission.state} />,
      run: () => onSelectNode(node.config.id),
    }));

    const actionItems: CommandEntry[] = [
      {
        id: "act-add-node",
        group: "actions",
        title: t("upstreams.addNode"),
        subtitle: t("editor.addTitle"),
        keywords: "add create new node upstream 添加 创建 节点",
        icon: <Plus size={15} />,
        run: onAddNode,
      },
      {
        id: "act-refresh",
        group: "actions",
        title: t("common.refresh"),
        keywords: "refresh reload sync 刷新 同步",
        icon: <RefreshCw size={15} />,
        run: onRefresh,
      },
      {
        id: "act-toggle-live",
        group: "actions",
        title: paused ? t("common.resumeSync") : t("common.pauseSync"),
        keywords: "live pause resume polling auto sync 实时 暂停 恢复",
        icon: paused ? <Play size={15} /> : <Pause size={15} />,
        run: onTogglePaused,
      },
      {
        id: "act-theme-dark",
        group: "actions",
        title: `${t("theme.label")}: ${t("theme.dark")}`,
        keywords: "theme dark mode appearance 主题 深色 暗色",
        icon: <Moon size={15} />,
        run: () => onSetColorScheme("dark"),
      },
      {
        id: "act-theme-light",
        group: "actions",
        title: `${t("theme.label")}: ${t("theme.light")}`,
        keywords: "theme light mode appearance 主题 浅色 亮色",
        icon: <Sun size={15} />,
        run: () => onSetColorScheme("light"),
      },
      {
        id: "act-theme-auto",
        group: "actions",
        title: `${t("theme.label")}: ${t("theme.auto")}`,
        keywords: "theme system auto appearance 主题 跟随系统",
        icon: <Monitor size={15} />,
        run: () => onSetColorScheme("auto"),
      },
      {
        id: "act-language",
        group: "actions",
        title: `${t("language.label")}: ${locale === "en" ? t("language.chinese") : t("language.english")}`,
        keywords: "language locale english chinese 语言 中文 英文",
        icon: <Languages size={15} />,
        run: () => setLocale(locale === "en" ? "zh-CN" : "en"),
      },
    ];

    return [...navItems, ...nodeItems, ...actionItems];
  }, [
    locale,
    nodes,
    onAddNode,
    onNavigate,
    onRefresh,
    onSelectNode,
    onSetColorScheme,
    onTogglePaused,
    paused,
    setLocale,
    t,
  ]);

  const filtered = useMemo(() => {
    const needle = query.trim().toLowerCase();
    if (!needle) return commands;
    return commands.filter(
      (item) =>
        item.title.toLowerCase().includes(needle) ||
        (item.subtitle?.toLowerCase().includes(needle) ?? false) ||
        item.keywords.toLowerCase().includes(needle),
    );
  }, [commands, query]);

  const safeIndex = filtered.length ? Math.min(activeIndex, filtered.length - 1) : 0;

  const execute = (item: CommandEntry) => {
    onClose();
    item.run();
  };

  const groups: { key: CommandEntry["group"]; label: string; items: CommandEntry[] }[] = (
    [
      {
        key: "nav" as const,
        label: t("command.groupNav"),
        items: filtered.filter((item) => item.group === "nav"),
      },
      {
        key: "nodes" as const,
        label: t("command.groupNodes"),
        items: filtered.filter((item) => item.group === "nodes"),
      },
      {
        key: "actions" as const,
        label: t("command.groupActions"),
        items: filtered.filter((item) => item.group === "actions"),
      },
    ] as const
  ).filter((group) => group.items.length > 0);

  return (
    <Modal
      opened={opened}
      onClose={onClose}
      withCloseButton={false}
      padding="sm"
      radius="md"
      size="md"
      yOffset="12vh"
      aria-label={t("command.trigger")}
    >
      <TextInput
        data-autofocus
        leftSection={<Search size={15} />}
        placeholder={t("command.placeholder")}
        aria-label={t("command.placeholder")}
        value={query}
        onChange={(event) => {
          setQuery(event.currentTarget.value);
          setActiveIndex(0);
        }}
        onKeyDown={(event) => {
          if (event.key === "ArrowDown" && filtered.length) {
            event.preventDefault();
            setActiveIndex((current) => (current + 1) % filtered.length);
          } else if (event.key === "ArrowUp" && filtered.length) {
            event.preventDefault();
            setActiveIndex((current) => (current - 1 + filtered.length) % filtered.length);
          } else if (event.key === "Enter" && filtered[safeIndex]) {
            event.preventDefault();
            execute(filtered[safeIndex]);
          }
        }}
      />
      <div className="command-palette-list" role="listbox">
        {groups.length === 0 ? (
          <div className="command-empty">{t("command.empty")}</div>
        ) : (
          groups.map((group) => (
            <div key={group.key}>
              <div className="command-group-label">{group.label}</div>
              {group.items.map((item) => {
                const flatIndex = filtered.indexOf(item);
                const active = flatIndex === safeIndex;
                return (
                  <button
                    key={item.id}
                    type="button"
                    role="option"
                    aria-selected={active}
                    className={`command-item${active ? " active" : ""}`}
                    onMouseEnter={() => setActiveIndex(flatIndex)}
                    onClick={() => execute(item)}
                  >
                    {item.icon}
                    <div className="command-item-text">
                      <strong>{item.title}</strong>
                      {item.subtitle && <span className="mono">{item.subtitle}</span>}
                    </div>
                    {item.badge}
                  </button>
                );
              })}
            </div>
          ))
        )}
      </div>
    </Modal>
  );
}
