// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { Suspense, useEffect, useRef, useState } from "react"
import {
  Link,
  NavLink,
  Outlet,
  useLocation,
  useNavigate,
  useNavigationType,
  useParams,
} from "react-router-dom"
import {
  ChevronRight,
  CircleUserRound,
  LogOut,
  Monitor,
  Moon,
  Search,
  Sun,
} from "lucide-react"
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarInset,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarProvider,
  SidebarTrigger,
  useSidebar,
} from "@/components/ui/sidebar"
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Button } from "@/components/ui/button"
import { Separator } from "@/components/ui/separator"
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import { CelluleMark } from "@/components/cellule-mark"
import { CommandPalette } from "@/components/command-palette"
import { EnvironmentBadge, Loading, Nothing } from "@/components/console-ui"
import {
  navigationFor,
  sectionOf,
  type NavigationGroup,
} from "@/components/navigation"
import { useTheme } from "@/components/theme-provider"
import type { Fleet } from "@/lib/api"
import { timeZone, useTimeZone } from "@/lib/preferences"
import { useRaftAvailable } from "@/lib/raft"
import { useSession } from "@/lib/session"

function FleetNavigation({
  fleet,
  groups,
}: {
  fleet: string
  groups: NavigationGroup[]
}) {
  const { pathname } = useLocation()
  const { setOpenMobile } = useSidebar()
  return (
    <nav aria-label="Fleet navigation">
      {groups.map((group) => (
        <SidebarGroup key={group.label}>
          <SidebarGroupLabel>{group.label}</SidebarGroupLabel>
          <SidebarGroupContent>
            <SidebarMenu>
              {group.links.map(({ path, label, icon: Icon }) => {
                const target = `/fleets/${encodeURIComponent(fleet)}/${path}`
                return (
                  <SidebarMenuItem key={path}>
                    <SidebarMenuButton
                      asChild
                      isActive={
                        pathname === target || pathname.startsWith(`${target}/`)
                      }
                    >
                      <NavLink to={target} onClick={() => setOpenMobile(false)}>
                        <Icon aria-hidden />
                        <span>{label}</span>
                      </NavLink>
                    </SidebarMenuButton>
                  </SidebarMenuItem>
                )
              })}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      ))}
    </nav>
  )
}

function FleetSwitcher({
  selected,
  section,
}: {
  selected: Fleet
  /** The page to keep, if the other fleet is sure to have it. */
  section: string
}) {
  const navigate = useNavigate()
  const { session } = useSession()
  return (
    <div className="fleet-switcher">
      <span className="eyebrow">Fleet</span>
      <Select
        value={selected.id}
        onValueChange={(value) =>
          void navigate(`/fleets/${encodeURIComponent(value)}/${section}`)
        }
      >
        <SelectTrigger className="w-full" aria-label="Select fleet">
          <SelectValue>{selected.name}</SelectValue>
        </SelectTrigger>
        <SelectContent>
          <SelectGroup>
            {session.fleets.map((fleet) => (
              <SelectItem value={fleet.id} key={fleet.id}>
                {fleet.name}
                <small className="text-muted-foreground">
                  {fleet.environment}
                </small>
              </SelectItem>
            ))}
          </SelectGroup>
        </SelectContent>
      </Select>
    </div>
  )
}

const apple = /Mac|iPhone|iPad/.test(navigator.platform)

function SearchButton({ onOpen }: { onOpen: () => void }) {
  const { setOpenMobile } = useSidebar()
  return (
    <Button
      variant="outline"
      className="search-button"
      onClick={() => {
        setOpenMobile(false)
        onOpen()
      }}
    >
      <Search data-icon="inline-start" />
      Search
      <kbd aria-hidden>{apple ? "⌘K" : "Ctrl K"}</kbd>
    </Button>
  )
}

function ThemeSwitcher() {
  const { theme, setTheme } = useTheme()
  return (
    <div className="theme-switcher">
      <ToggleGroup
        type="single"
        value={theme}
        onValueChange={(value) => {
          if (value === "light" || value === "dark" || value === "system")
            setTheme(value)
        }}
        spacing={1}
        size="sm"
        aria-label="Color theme"
      >
        <ToggleGroupItem
          value="light"
          aria-label="Light theme"
          title="Light theme"
        >
          <Sun aria-hidden />
        </ToggleGroupItem>
        <ToggleGroupItem
          value="system"
          aria-label="System theme"
          title="System theme"
        >
          <Monitor aria-hidden />
        </ToggleGroupItem>
        <ToggleGroupItem
          value="dark"
          aria-label="Dark theme"
          title="Dark theme"
        >
          <Moon aria-hidden />
        </ToggleGroupItem>
      </ToggleGroup>
    </div>
  )
}

function ZoneSwitch() {
  const zone = useTimeZone()
  return (
    <button
      type="button"
      className="zone-switch"
      onClick={() => timeZone.set(zone === "utc" ? "local" : "utc")}
    >
      Times in{" "}
      {zone === "utc"
        ? "UTC"
        : `local time (${Intl.DateTimeFormat().resolvedOptions().timeZone})`}
    </button>
  )
}

/** Starts a new page at its top, and puts the keyboard there as well. */
function useArrival() {
  const { pathname } = useLocation()
  const type = useNavigationType()
  const main = useRef<HTMLElement>(null)
  const previous = useRef(pathname)
  useEffect(() => {
    if (previous.current === pathname) return
    previous.current = pathname
    // Going back keeps the browser's own scroll position.
    if (type !== "POP") window.scrollTo(0, 0)
    main.current?.focus({ preventScroll: true })
  }, [pathname, type])
  return main
}

export function ConsoleLayout() {
  const { fleet = "" } = useParams()
  const { session } = useSession()
  const selected = session.fleets.find((item) => item.id === fleet)
  return selected ? <FleetLayout selected={selected} /> : <NoFleetAccess />
}

function FleetLayout({ selected }: { selected: Fleet }) {
  const { session, logout } = useSession()
  const { pathname } = useLocation()
  const { available: raft } = useRaftAvailable(selected.id)
  const [searching, setSearching] = useState(false)
  const main = useArrival()
  const navigation = navigationFor(raft)
  const section = sectionOf(navigation, pathname)
  const home = `/fleets/${encodeURIComponent(selected.id)}/overview`

  useEffect(() => {
    const open = (event: KeyboardEvent) => {
      if (
        event.key.toLowerCase() !== "k" ||
        !(event.metaKey || event.ctrlKey) ||
        event.shiftKey ||
        event.altKey ||
        event.defaultPrevented
      )
        return
      event.preventDefault()
      setSearching(true)
    }
    window.addEventListener("keydown", open)
    return () => window.removeEventListener("keydown", open)
  }, [])

  return (
    <SidebarProvider>
      <a href="#main" className="skip-link">
        Skip to content
      </a>
      <Sidebar>
        <SidebarHeader>
          <Link to={home} className="brand">
            <CelluleMark />
            <span>
              cellule<span className="brand-caption">Fleet console</span>
            </span>
          </Link>
          <FleetSwitcher
            selected={selected}
            section={
              section && !section.path.startsWith("raft/")
                ? section.path
                : "overview"
            }
          />
          <SearchButton onOpen={() => setSearching(true)} />
        </SidebarHeader>
        <SidebarContent>
          <FleetNavigation fleet={selected.id} groups={navigation} />
        </SidebarContent>
        <SidebarFooter>
          <Separator />
          <div className="user-row">
            <CircleUserRound aria-hidden />
            <span>
              {session.user}
              <small>Signed in</small>
            </span>
            <Button
              variant="ghost"
              size="icon-sm"
              aria-label="Sign out"
              title="Sign out"
              onClick={logout}
            >
              <LogOut />
            </Button>
          </div>
        </SidebarFooter>
      </Sidebar>
      <SidebarInset className="min-w-0">
        <header className="topbar">
          <div className="console-breadcrumb">
            <SidebarTrigger />
            <Separator orientation="vertical" className="h-4" />
            <div className="topbar-fleet">
              <Link
                className="breadcrumb-fleet"
                to={home}
                title={selected.name}
              >
                {selected.name}
              </Link>
              <EnvironmentBadge environment={selected.environment} />
            </div>
            {section ? (
              <span className="breadcrumb-section">
                <ChevronRight aria-hidden />
                {section.label}
              </span>
            ) : null}
          </div>
          <ThemeSwitcher />
        </header>
        <main className="console-content" id="main" ref={main} tabIndex={-1}>
          <Suspense fallback={<Loading />}>
            {/* No filter, draft or row of one fleet may show under another. */}
            <Outlet key={selected.id} />
          </Suspense>
        </main>
        <footer className="console-footer">
          <span>Data reflects the last successful observation</span>
          <ZoneSwitch />
        </footer>
      </SidebarInset>
      <CommandPalette
        fleet={selected.id}
        navigation={navigation}
        raft={raft}
        open={searching}
        onOpenChange={setSearching}
      />
    </SidebarProvider>
  )
}

/** For an address that names a fleet this user cannot open, or that has none. */
export function NoFleetAccess() {
  const { fleet } = useParams()
  const { session, logout } = useSession()
  useEffect(() => {
    document.title = "No fleet access · Cellule"
  }, [])
  return (
    <main className="standalone-page">
      <Nothing
        title={fleet ? `You cannot open “${fleet}”` : "No fleet access"}
        description={
          fleet
            ? "The console has no fleet with this ID, or your account cannot see it."
            : "Ask your console administrator to grant metadata access to a configured fleet."
        }
      >
        {session.fleets.length ? (
          <ul className="fleet-choices" aria-label="Fleets you can open">
            {session.fleets.map((item) => (
              <li key={item.id}>
                <Link to={`/fleets/${encodeURIComponent(item.id)}/overview`}>
                  {item.name}
                  <EnvironmentBadge environment={item.environment} />
                </Link>
              </li>
            ))}
          </ul>
        ) : null}
        <Button variant="outline" onClick={logout}>
          <LogOut data-icon="inline-start" />
          Sign out
        </Button>
      </Nothing>
    </main>
  )
}
