# Maglane resource model

Maglane imports, checks, and organizes proxy routes for workspaces. User accounts gain access to workspace resources through memberships.

## Language

**User account**:
A person's login identity and personal credentials. A user account does not own managed infrastructure or contribute capacity.
_Avoid_: Workspace account, customer account

**Workspace**:
Maglane's resource, collaboration, quota, and subscription boundary. A workspace may have one member or many without changing its ownership model.
_Avoid_: Account, organization, team

**Workspace membership**:
A user account's access to one workspace, including its role and billing-administrator status. Removing a membership changes access only.
_Avoid_: Proxy access, seat ownership

**Workspace invitation**:
A workspace-owned, time-limited offer for an existing user account to become a workspace member with a specified role and billing-administrator status. It grants no workspace access before acceptance and remains manageable when its inviter leaves.
_Avoid_: Workspace membership, immediate member addition

**Workspace role**:
A membership's permission level inside one workspace. Workspace roles are owner, admin, operator, and viewer.
_Avoid_: User role, global role

**Workspace subscription**:
A workspace's plan and billing lifecycle. Member subscriptions and pooled member allowances do not exist.
_Avoid_: User subscription, donated plan

**Check allowance**:
A workspace's monthly number of checks. One check is one outbound request to a judge for that workspace; each retry is another check. The checker charges each request just before sending it, independently of proxy history, and stops sending a workspace's requests once its allowance is used up. Usage counts in the month the request was made. Maglane spreads the remaining allowance evenly over the rest of the month, which sets the workspace's check cadence. An administrator may make it unlimited. An unlimited workspace must choose a fixed interval, and runs hourly until it does.
_Avoid_: Check interval setting, checker timer

**Scrape allowance**:
A workspace's monthly number of scrapes. One scrape is one fetch of one subscribed scrape source for that workspace. It sets the workspace's scrape cadence the same way a check allowance sets check cadence.
_Avoid_: Scraper timer

**Check cadence**:
The interval between a workspace's checks. It is automatic by default, derived from the remaining allowance, active routes and enabled protocols. Workspace operators may choose a fixed interval instead, which runs until the allowance is used up. Either way, its lower limit is the subscription's minimum check interval. Administrators set allowances, never cadence.
_Avoid_: Global check interval

**Cadence point**:
A moment at which one workspace is due on one of its proxy routes. A check cadence gives each route its own points: one per interval for a fixed interval, and for an automatic cadence points that are between half and twice the cadence apart and average it. A route is queued for the earliest point of any workspace that manages it. A dequeue checks it for the workspaces that have reached one of theirs, and for those whose next point comes before the route's next visit, which share the check. The points of all workspaces on one route are laid over each other, so equal cadences share every check.
_Avoid_: Route interval, due window

**Workspace capacity**:
The maximum number of managed proxies that may be active in a workspace. Capacity belongs to the workspace and does not change when a member leaves.
_Avoid_: Space, member allowance, donated slots

**Proxy route**:
A host and port combined with one exact credential pair. The host may be an IP address or DNS hostname, and DNS changes do not create a new route. Check measurements and reputation belong to this identity.
_Avoid_: Proxy endpoint, proxy record

**IP intelligence**:
Provider observations about one public IP's location, network, and observed proxy or VPN use. Proxy routes using that IP share this evidence independently of their credentials and check health.
_Avoid_: Proxy reputation, managed proxy health

**Managed proxy**:
A workspace's management of one proxy route, including its encrypted credential copy, lifecycle state, failure state, and tag assignments. One workspace-to-route association consumes one unit of managed route capacity.
_Avoid_: Proxy access, user proxy, proxy permission

**Paused managed proxy**:
A managed proxy retained by its workspace but excluded from active checking and rotation.
_Avoid_: Deleted proxy, removed proxy

**Managed proxy deletion**:
Removal of a workspace's management of a proxy route, including its failure state and tag assignments. Other workspaces' management of the same route is unaffected.
_Avoid_: Route deletion, proxy ban

**Failure streak**:
The number of consecutive eligible check cycles in which a managed proxy had no successful result. A successful cycle ends the streak.
_Avoid_: Total failures, failed requests

**Failure action**:
A workspace's chosen response when a managed proxy reaches its failure-streak threshold, either pausing or deleting that managed proxy.
_Avoid_: Automatic removal, failure cleanup

**Proxy tag**:
A workspace-owned name and color used to classify that workspace's managed proxies.
_Avoid_: Global proxy label, route tag

**Tag assignment**:
The association between one proxy tag and one managed proxy. A managed proxy may have several tag assignments.
_Avoid_: Proxy category

**Default checker settings**:
A workspace's baseline checker settings for every managed proxy in that workspace.
_Avoid_: Global checker settings, personal checker settings

**Tag checker rule**:
A workspace's adjustment to checker settings for managed proxies assigned one particular proxy tag.
_Avoid_: Tag default, proxy checker category

**Checker profile**:
The selected proxy protocols and shared transport, timeout, and retry choices in a workspace's Default settings or one tag checker rule.
_Avoid_: Per-protocol budget, protocol profile

**Effective checker settings**:
The checker settings applicable to one managed proxy after combining its workspace's defaults with every matching tag checker rule.
_Avoid_: Global tag settings, selected editor settings

**Managed proxy health**:
A workspace's assessment of a managed proxy based on results for its effective checker settings. Results from other workspaces or obsolete settings do not determine this assessment.
_Avoid_: Global proxy health, shared workspace health

**Rotating proxy**:
A named, workspace-owned listener that selects upstream proxy routes according to its routing policy.
_Avoid_: Proxy route, upstream connection

**Rotator pool**:
The upstream proxy routes governed by one rotating proxy's routing policy. Its usable routes are those that currently qualify for selection.
_Avoid_: Workspace, proxy tag, separate pool resource

**Rotator traffic**:
What happened to the requests clients sent through a rotating proxy. Every request has one outcome: Maglane got an answer or opened a tunnel, it failed, or the client left first. An answer with an error status still counts as answered, because the target or the upstream route may have sent it.
_Avoid_: Success rate, proxy health

**Failed share**:
The part of a rotating proxy's requests for which Maglane got no answer and opened no tunnel. Requests the client gave up on are left out.
_Avoid_: Success rate, checker success rate, uptime

**Alert rule**:
A workspace-owned threshold condition for a rotator pool or the whole workspace, with selected delivery destinations.
_Avoid_: Alert message, individual-proxy alert

**Alert incident**:
A sustained breach of one alert rule, tracked until sustained recovery or a configuration change closes it.
_Avoid_: Failed proxy, notification, check result

**Alert destination**:
A workspace's shared recipient or integration channel for incident messages.
_Avoid_: Member preference, workspace member

**Checker success rate**:
The proportion of historical checker attempts that passed that workspace's validation in the observation window. A rotator's measurement covers workspace attempts for its upstream protocol over TCP, including failures outside its currently usable pool.
_Avoid_: Customer-traffic success rate, usable-route percentage

**Checker rule priority**:
The relative precedence of tag checker rules that match the same managed proxy. Higher-priority rules apply after lower-priority rules.
_Avoid_: Tag creation order, tag name order

**Scrape source**:
A webpage URL from which Maglane extracts proxy routes.
_Avoid_: Proxy provider, source website

**Source subscription**:
A workspace's use of one scrape source, including its source settings.
_Avoid_: Source ownership, personal source

**Source tagging rule**:
A workspace's selection of tags to add to managed proxies observed in each future scrape of one subscribed source. These assignments accumulate with existing tags and remain until explicitly removed.
_Avoid_: Source label, automatic proxy category

**Organization**:
A future billing and identity parent for several workspaces. Organizations are not part of the current ownership path.
_Avoid_: Workspace

**Team**:
A future permission group inside one workspace. A team does not own resources or capacity.
_Avoid_: Workspace, membership
