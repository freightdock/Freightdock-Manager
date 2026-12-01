//! Stacks (G4): where a stack's new workloads go, and the reconcile that makes each worker run what the state says.
//!
//! Placement is decided by the manager that takes the deploy, from its copy of the state, and written into the entry
//! (`Entry::StackDeployed::placements`), so applying it stays deterministic. `place` (G5) weighs constraints,
//! preferences, spread, host ports and reservations.
//!
//! The reconcile runs on the manager each worker is connected to, against the containers that worker reported in its
//! latest heartbeat (`Sessions::fresh_reports`). Whatever differs becomes a command, one per workload at a time (the
//! state refuses a second while one is open, which is also what keeps two managers from racing on a workload). Every
//! op is idempotent on the worker, so a command made from a report a moment old does no harm.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use freightdock_proto::v1::WorkloadState;

use crate::state::{ClusterState, CommandRecord, CommandStatus, Entry, Ms, Node, Op, Resources, ServiceSpec, Workload};
use crate::{Manager, now_ms};

/// What a node holds already, as placement counts it.
#[derive(Default)]
struct Held {
    load: usize,
    ports: BTreeSet<(u32, String)>,
    reserved: Resources,
}

fn host_ports(spec: &ServiceSpec) -> BTreeSet<(u32, String)> {
    spec.ports.iter().filter(|p| p.host_port != 0).map(|p| (p.host_port, p.protocol.clone())).collect()
}

/// Whether `need` fits beside `held` on `n`. A node that did not report its size takes anything.
fn fits(n: &Node, held: &Resources, need: &Resources) -> bool {
    let (cpus, mem) = n.report.as_ref().map_or((0, 0), |r| (r.cpu_count as u64 * 1000, r.memory_total_bytes));
    (cpus == 0 || need.cpu_millis == 0 || held.cpu_millis + need.cpu_millis <= cpus) && (mem == 0 || need.memory_bytes == 0 || held.memory_bytes + need.memory_bytes <= mem)
}

/// Places the workloads of `stack` that need a node: new ones, ones whose node is gone, and ones whose node no longer
/// meets their service's constraints (moved). Candidates are the nodes in `eligible` that meet every constraint, have
/// none of the host ports taken (only off the overlay: on it the mesh publishes them, G10.2) and room for the reservation; of those, the one that meets the most preferences, then
/// holds the fewest of the service's replicas in its spread groups and on itself, then the fewest workloads, then the
/// lowest id. `only`, when not empty, is the nodes chosen for the stack: the others are no candidates, and a workload
/// on one of them is moved. An error names the first workload with nowhere to go, and why.
pub fn place(s: &ClusterState, stack: &str, services: &BTreeMap<String, ServiceSpec>, eligible: &[String], only: &[String]) -> Result<BTreeMap<String, String>, String> {
    place_with(s, stack, services, eligible, only, &[])
}

/// `place`, minding `unpulled` (node, image): a node that could not pull a service's image is no candidate for it,
/// and a workload placed on one is placed again (it cannot run there; one that runs has its image).
pub fn place_with(s: &ClusterState, stack: &str, services: &BTreeMap<String, ServiceSpec>, eligible: &[String], only: &[String], unpulled: &[(String, String)]) -> Result<BTreeMap<String, String>, String> {
    let cannot_pull = |n: &str, image: &str| {
        let image = crate::prepull::canonical(image);
        unpulled.iter().any(|(un, ui)| un == n && crate::prepull::canonical(ui) == image)
    };
    let allowed = |n: &str| only.is_empty() || only.iter().any(|o| o == n);
    let wanted = ClusterState::wanted(stack, services);
    let keep: BTreeSet<&String> = wanted.iter().map(|w| &w.0).collect();
    // A placed workload of this stack stays where it is while its node exists and meets its constraints.
    let stays = |w: &Workload| -> bool {
        let Some(n) = w.node_id.as_ref().and_then(|id| s.nodes.get(id)) else { return false };
        if w.stack != stack {
            return true;
        }
        let sp = &services[&w.service];
        allowed(&n.id) && sp.placement.constraints.iter().all(|c| c.holds(n)) && !cannot_pull(&n.id, &sp.image)
    };
    let spec_of = |w: &Workload| -> Option<&ServiceSpec> { if w.stack == stack { services.get(&w.service) } else { s.stacks.get(&w.stack)?.services.get(&w.service) } };
    let mut held: HashMap<&str, Held> = HashMap::new();
    // Where the replicas of each of this stack's services are: (service, node).
    let mut replicas: Vec<(&str, &str)> = vec![];
    for w in s.workloads.values().filter(|w| (w.stack != stack || keep.contains(&w.id)) && stays(w)) {
        let node = w.node_id.as_deref().expect("stays");
        let h = held.entry(node).or_default();
        h.load += 1;
        // Only a workload off the overlay has Docker bind its ports on the node (G10.2).
        if s.address(&w.id).is_none() {
            h.ports.extend(host_ports(&w.spec));
        }
        if let Some(sp) = spec_of(w) {
            h.reserved.cpu_millis += sp.placement.reserve.cpu_millis;
            h.reserved.memory_bytes += sp.placement.reserve.memory_bytes;
        }
        if w.stack == stack {
            replicas.push((w.service.as_str(), node));
        }
    }
    let nodes: Vec<&Node> = eligible.iter().filter(|id| allowed(id)).filter_map(|id| s.nodes.get(id)).collect();
    // On the overlay (it has, or will get, a /24) the mesh answers its ports and Docker binds none on the node.
    let on_overlay = s.stacks.get(stack).and_then(|st| st.net).is_some() || s.stacks.values().filter(|st| st.net.is_some()).count() < 254;
    let mut out = BTreeMap::new();
    for (id, svc, _) in &wanted {
        if s.workloads.get(id).is_some_and(stays) {
            continue;
        }
        let spec = &services[svc];
        let p = &spec.placement;
        let needs = if on_overlay { BTreeSet::new() } else { host_ports(spec) };
        let meets: Vec<&Node> = nodes.iter().copied().filter(|n| p.constraints.iter().all(|c| c.holds(n))).collect();
        let gets: Vec<&Node> = meets.iter().copied().filter(|n| !cannot_pull(&n.id, &spec.image)).collect();
        let free: Vec<&Node> = gets.iter().copied().filter(|n| held.get(n.id.as_str()).is_none_or(|h| h.ports.is_disjoint(&needs))).collect();
        let room: Vec<&Node> = free.iter().copied().filter(|n| fits(n, &held.get(n.id.as_str()).map(|h| h.reserved).unwrap_or_default(), &p.reserve)).collect();
        // Kept apart (both ways): from this stack's services as placed so far, and from other stacks' as they are.
        let apart = |other_stack: &str, other: &str, other_spec: Option<&ServiceSpec>| {
            let (mine, theirs) = if other_stack == stack { (other.to_string(), svc.to_string()) } else { (format!("{other_stack}/{other}"), format!("{stack}/{svc}")) };
            p.apart.contains(&mine) || other_spec.is_some_and(|o| o.placement.apart.contains(&theirs))
        };
        let mut in_the_way = BTreeSet::new();
        let away: Vec<&Node> = room
            .iter()
            .copied()
            .filter(|n| {
                let mine: Vec<String> = replicas.iter().filter(|(sv, on)| *on == n.id && *sv != svc.as_str() && apart(stack, sv, services.get(*sv))).map(|(sv, _)| sv.to_string()).collect();
                let other: Vec<String> = s.workloads.values().filter(|w| w.stack != stack && w.node_id.as_deref() == Some(n.id.as_str()) && apart(&w.stack, &w.service, spec_of(w))).map(|w| format!("{}/{}", w.stack, w.service)).collect();
                let clear = mine.is_empty() && other.is_empty();
                in_the_way.extend(mine.into_iter().chain(other));
                clear
            })
            .collect();
        let why = if nodes.is_empty() && !only.is_empty() {
            Some(format!("none of the nodes chosen for it can take it now ({})", only.join(", ")))
        } else if nodes.is_empty() {
            Some("none is connected with Docker".to_string())
        } else if meets.is_empty() {
            Some(format!("none meets {}", p.constraints.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")))
        } else if gets.is_empty() {
            Some(format!("none can get its image {} (it could not be pulled on {})", spec.image, meets.iter().map(|n| n.display_name()).collect::<Vec<_>>().join(", ")))
        } else if free.is_empty() {
            Some("every node that could already publishes one of its host ports".to_string())
        } else if room.is_empty() {
            Some("none has room for its reservation".to_string())
        } else if away.is_empty() {
            Some(format!("every node that could holds a service it is kept apart from ({})", in_the_way.into_iter().collect::<Vec<_>>().join(", ")))
        } else {
            None
        };
        if let Some(why) = why {
            return Err(format!("no node can take {id}: {why}"));
        }
        let score = |n: &Node| {
            let labels = n.all_labels();
            let misses = p.prefer.iter().filter(|c| !c.holds(n)).count();
            let spread: Vec<usize> = p
                .spread
                .iter()
                .map(|k| {
                    let mine = labels.get(k);
                    replicas.iter().filter(|(sv, on)| sv == svc && s.nodes.get(*on).map(|o| o.all_labels().get(k).cloned()) == Some(mine.cloned())).count()
                })
                .collect();
            let here = replicas.iter().filter(|(sv, on)| sv == svc && *on == n.id).count();
            let load = held.get(n.id.as_str()).map_or(0, |h| h.load);
            (misses, spread, here, load, n.id.clone())
        };
        let node = away.into_iter().min_by_key(|n| score(n)).expect("away is not empty");
        let h = held.entry(node.id.as_str()).or_default();
        h.load += 1;
        h.ports.extend(needs);
        h.reserved.cpu_millis += p.reserve.cpu_millis;
        h.reserved.memory_bytes += p.reserve.memory_bytes;
        replicas.push((svc.as_str(), node.id.as_str()));
        out.insert(id.clone(), node.id.clone());
    }
    Ok(out)
}

/// What placement leaves out besides unhealthy nodes: (node, storage) that fails or cannot be mounted there, and
/// (node, image) that could not be pulled there.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Sick {
    pub storage: Vec<(String, String)>,
    pub images: Vec<(String, String)>,
}

impl Sick {
    pub fn of_storage(storage: Vec<(String, String)>) -> Self {
        Sick { storage, images: vec![] }
    }
}

/// Each node and image whose latest run there failed in its pull (the worker says `pulling <image>: ...`, and only
/// when it has no copy of its own): a registry that refuses it, or an image built on one node and never pushed. A
/// later run there that got past the pull clears it; the record goes when the command is pruned.
pub fn unpullable(s: &ClusterState) -> Vec<(String, String)> {
    let mut last: BTreeMap<(String, String), (&CommandRecord, &String)> = BTreeMap::new();
    for c in s.commands.values().filter(|c| c.status.is_terminal()) {
        let Op::RunContainer { image, .. } = &c.op else { continue };
        let key = (c.node_id.clone(), crate::prepull::canonical(image));
        if last.get(&key).is_none_or(|(l, _)| (l.updated_at, &l.id) < (c.updated_at, &c.id)) {
            last.insert(key, (c, image));
        }
    }
    last.into_iter().filter(|(_, (c, _))| c.status == CommandStatus::Failed && c.message.starts_with("pulling ")).map(|((n, _), (_, image))| (n, image.clone())).collect()
}

/// The eligible nodes a stack's new placements may go to (G11.8): none that says one of the storages the stack keeps
/// volumes on fails there. A workload already on such a node stays (`place` keeps it), so a passing hiccup moves nothing.
pub fn sound_for<'a>(eligible: &[String], storages: impl IntoIterator<Item = &'a str>, sick: &[(String, String)]) -> Vec<String> {
    let uses: BTreeSet<&str> = storages.into_iter().collect();
    eligible.iter().filter(|n| !sick.iter().any(|(sn, st)| sn == *n && uses.contains(st.as_str()))).cloned().collect()
}

/// Each node and storage it cannot mount (an unprivileged container mounts nothing; a kernel without the client mounts
/// none of that kind): left out for that storage as a failing one is, so a workload with volumes there never goes to
/// a node that would only fail to run it.
pub fn unmountable(s: &ClusterState) -> Vec<(String, String)> {
    let mut out = vec![];
    for n in s.nodes.values() {
        let Some(r) = &n.report else { continue };
        for st in s.storage.values() {
            if r.can_mount(st.driver).is_err() {
                out.push((n.id.clone(), st.name.clone()));
            }
        }
    }
    out
}

/// Whether a stack's volumes (`volumes`, of `stack`) would share a folder on a storage with another volume, or have one
/// inside another's: two writers in one folder, which the leases (one per volume) would not keep apart. The stack's
/// own deployed volumes are not met, as a redeploy replaces them. Says which, else None.
pub fn folder_clash(s: &ClusterState, stack: &str, volumes: &BTreeMap<String, crate::state::StackVolume>) -> Option<String> {
    let mine: Vec<(String, &str, String)> = volumes.iter().map(|(n, v)| (format!("volume {n}"), v.storage.as_str(), v.dir(stack, n))).collect();
    let others: Vec<(String, &str, String)> = s.stacks.values().filter(|st| st.name != stack).flat_map(|st| st.volumes.iter().map(move |(n, v)| (format!("stack {}'s volume {n}", st.name), v.storage.as_str(), v.dir(&st.name, n)))).collect();
    let inside = |a: &str, b: &str| a.len() > b.len() && a.starts_with(b) && a.as_bytes()[b.len()] == b'/';
    for (i, (what, st, dir)) in mine.iter().enumerate() {
        for (who, ost, odir) in mine.iter().skip(i + 1).chain(others.iter()) {
            if st != ost {
                continue;
            }
            if dir == odir {
                return Some(format!("{what}: folder {dir} on storage {st} is {who}'s already; give it another path"));
            }
            if inside(dir, odir) || inside(odir, dir) {
                return Some(format!("{what}: folder {dir} on storage {st} and {who}'s folder {odir} are one inside the other; give it another path"));
            }
        }
    }
    None
}

/// `place` on the nodes `sound_for` leaves, the stack keeping volumes on `storages`; when nothing fits, the error says
/// which nodes were left out for their storage, else "none meets" would hide it.
pub fn place_minding<'a>(s: &ClusterState, stack: &str, services: &BTreeMap<String, ServiceSpec>, eligible: &[String], only: &[String], storages: impl IntoIterator<Item = &'a str> + Clone, sick: &Sick) -> Result<BTreeMap<String, String>, String> {
    let sound = sound_for(eligible, storages.clone(), &sick.storage);
    place_with(s, stack, services, &sound, only, &sick.images).map_err(|e| {
        let uses: BTreeSet<&str> = storages.into_iter().collect();
        let out: Vec<String> = sick
            .storage
            .iter()
            .filter(|(n, st)| eligible.contains(n) && uses.contains(st.as_str()))
            .map(|(n, st)| {
                let node = s.nodes.get(n);
                let name = node.map_or_else(|| n.clone(), |x| x.display_name());
                let cannot = node.and_then(|x| x.report.as_ref()).zip(s.storage.get(st)).and_then(|(r, sto)| r.can_mount(sto.driver).err().map(|why| (sto.driver, why)));
                match cannot {
                    Some((driver, why)) => format!("{name} cannot mount storage {st} ({}): {why}", driver.word()),
                    None => format!("storage {st} fails on {name}"),
                }
            })
            .collect();
        if out.is_empty() { e } else { format!("{e}; left out: {}", out.join(", ")) }
    })
}

/// The workloads to put on other nodes: of each stack, those on a node that no longer qualifies (its labels changed,
/// or it is no longer one chosen for the stack) and that `place` has another for. One with nowhere to go stays.
pub fn replacements(s: &ClusterState, eligible: &[String], sick: &Sick) -> Vec<(String, BTreeMap<String, String>)> {
    let mut out = vec![];
    for st in s.stacks.values() {
        let eligible = &sound_for(eligible, st.volumes.values().map(|v| v.storage.as_str()), &sick.storage);
        // A service with a workload that has nowhere to go is left out (its workloads stay), and the rest tried again.
        let mut services = st.services.clone();
        let p = loop {
            match place_with(s, &st.name, &services, eligible, &st.nodes, &sick.images) {
                Ok(p) => break Some(p),
                Err(e) => {
                    let stuck = e.strip_prefix("no node can take ").and_then(|r| r.split(':').next()).and_then(|id| s.workloads.get(id)).map(|w| w.service.clone());
                    match stuck {
                        Some(svc) if services.remove(&svc).is_some() && !services.is_empty() => {}
                        _ => break None,
                    }
                }
            }
        };
        let Some(p) = p else { continue };
        let moves: BTreeMap<String, String> = p.into_iter().filter(|(id, n)| s.workloads.get(id).and_then(|w| w.node_id.as_ref()).is_some_and(|on| on != n)).collect();
        if !moves.is_empty() {
            out.push((st.name.clone(), moves));
        }
    }
    out
}

/// The op that brings one workload from what its node reported to what the state wants, if one is needed.
fn op_for(w: &Workload, net: Option<crate::state::Attach>, storage: Vec<crate::state::StorageMount>, run: bool, actual: Option<&WorkloadState>) -> Option<Op> {
    let up = actual.is_some_and(|a| matches!(a.state.as_str(), "running" | "restarting" | "paused" | "removing"));
    // One that exited at this generation is run again only as its restart policy says.
    let exited = actual.filter(|a| matches!(a.state.as_str(), "exited" | "dead") && a.generation == w.generation);
    if run && exited.is_some_and(|a| !w.spec.restart.again_after(a.exit_code)) {
        return None;
    }
    // A container not on its overlay address (made before its node knew the overlay) is made again; one whose worker
    // reports no addresses says nothing either way.
    let placed_right = actual.is_none_or(|a| a.addresses.is_empty() || net.as_ref().is_none_or(|n| a.addresses.contains(&n.address)));
    let current = actual.is_some_and(|a| a.generation == w.generation) && placed_right;
    if run && !(up && current) {
        return Some(Op::RunContainer {
            workload_id: w.id.clone(),
            image: w.spec.image.clone(),
            name: w.container_name(),
            command: w.spec.command.clone(),
            env: w.spec.env.clone(),
            labels: w.spec.labels.iter().map(|(k, v)| (k.clone(), v.clone())).chain([("io.freightdock.stack".to_string(), w.stack.clone()), ("io.freightdock.service".to_string(), w.service.clone())]).collect(),
            generation: w.generation,
            // A stack, the UI's too, is reached on the pool or not at all, never on a node's own address: Docker
            // publishes nothing.
            ports: vec![],
            volumes: w.spec.volumes.clone(),
            limits: w.spec.limits,
            net,
            storage,
        });
    }
    if !run && actual.is_some_and(|a| a.state == "running") {
        return Some(Op::StopContainer { workload_id: w.id.clone(), timeout_s: 0 });
    }
    None
}

/// Whether a reported container is a stack's (its workload id is `<stack>.<service>.<slot>`). Only those are removed
/// when the state does not hold them; one run by hand under a plain id is left alone.
pub fn is_stack_workload(id: &str) -> bool {
    let p: Vec<&str> = id.split('.').collect();
    p.len() == 3 && !p[0].is_empty() && !p[1].is_empty() && p[2].parse::<u32>().is_ok()
}

/// What `node` needs done at `now`: (workload id, op), at most one per workload, none for a busy one.
pub fn reconcile(s: &ClusterState, node: &str, actual: &[WorkloadState], busy: &BTreeSet<String>, now: Ms) -> Vec<(String, Op)> {
    let mut out = vec![];
    let mut wanted = BTreeSet::new();
    for w in s.workloads_on(node) {
        wanted.insert(w.id.as_str());
        if busy.contains(&w.id) {
            continue;
        }
        // Moved back here while its old copy here retires: that copy (maybe stopping already) goes first; another
        // node serves it meanwhile.
        if w.retiring.as_ref().is_some_and(|r| r.node == node) {
            match actual.iter().find(|a| a.workload_id == w.id) {
                Some(a) if a.state == "running" => out.push((w.id.clone(), Op::StopContainer { workload_id: w.id.clone(), timeout_s: 0 })),
                Some(_) => out.push((w.id.clone(), Op::RemoveContainer { workload_id: w.id.clone() })),
                None => {}
            }
            continue;
        }
        if let Some(op) = op_for(w, s.attach(w), s.storage_mounts(w), s.should_run(w), actual.iter().find(|a| a.workload_id == w.id)) {
            // Moved here: not run while its old node may still run it (G5.5).
            if matches!(op, Op::RunContainer { .. }) && s.waits_for_old(w) {
                continue;
            }
            out.push((w.id.clone(), op));
        }
    }
    // Moving live off this node: its copy here keeps serving until the new node runs it.
    for w in s.handing_over(node).filter(|w| s.should_run(w)) {
        wanted.insert(w.id.as_str());
    }
    // Moved live off this node and served by the new one: its copy here finishes what it was sent, then stops with
    // its stop grace rather than being killed with requests still in it.
    for w in s.retiring_on(node).filter(|w| w.node_id.as_deref() != Some(node)) {
        if busy.contains(&w.id) {
            wanted.insert(w.id.as_str());
            continue;
        }
        let Some(a) = actual.iter().find(|a| a.workload_id == w.id) else { continue };
        if a.state == "running" {
            wanted.insert(w.id.as_str());
            if w.retiring.as_ref().is_some_and(|r| now >= r.until) {
                out.push((w.id.clone(), Op::StopContainer { workload_id: w.id.clone(), timeout_s: 0 }));
            }
        }
    }
    for a in actual {
        if !wanted.contains(a.workload_id.as_str()) && is_stack_workload(&a.workload_id) && !busy.contains(&a.workload_id) {
            out.push((a.workload_id.clone(), Op::RemoveContainer { workload_id: a.workload_id.clone() }));
        }
    }
    out
}

/// The workloads that moved away from `node` and have no copy left running there: its manager says so
/// (`WorkloadLeft`), and their new node runs them.
pub fn left(s: &ClusterState, node: &str, actual: &[WorkloadState]) -> Vec<String> {
    let up = |a: &WorkloadState| matches!(a.state.as_str(), "running" | "restarting" | "paused" | "removing" | "created");
    let from_here = |w: &Workload| w.leaving.as_deref() == Some(node) || w.retiring.as_ref().is_some_and(|r| r.node == node);
    s.workloads
        .values()
        .filter(|w| from_here(w) && !actual.iter().any(|a| a.workload_id == w.id && up(a)))
        .map(|w| w.id.clone())
        .collect()
}

/// The workloads moving live onto `node` that it runs now, made for their current spec: their old copy may go
/// (`WorkloadArrived`).
pub fn arrived(s: &ClusterState, node: &str, actual: &[WorkloadState]) -> Vec<String> {
    s.workloads_on(node)
        .filter(|w| w.handover.is_some() && w.retiring.as_ref().is_none_or(|r| r.node != node) && actual.iter().any(|a| a.workload_id == w.id && a.state == "running" && a.generation == w.generation))
        .map(|w| w.id.clone())
        .collect()
}

/// Where a move on request takes workload `id`: to `to`, if given, only when placement would put it there (it meets
/// its constraints and has room, so it is not moved away again at once); else where placement puts it. Never the node
/// it is on.
pub fn move_target(s: &ClusterState, id: &str, to: Option<&str>, eligible: &[String], sick: &Sick) -> Result<String, String> {
    let w = s.workloads.get(id).ok_or_else(|| format!("no such workload {id}"))?;
    let st = s.stacks.get(&w.stack).ok_or_else(|| format!("no such stack {}", w.stack))?;
    let here = w.node_id.as_deref();
    if let Some(t) = to {
        if Some(t) == here {
            return Err(format!("{id} is on that node already"));
        }
        if !eligible.iter().any(|n| n == t) {
            return Err(format!("{} takes no workloads now (not healthy, being fenced or drained)", s.nodes.get(t).map_or_else(|| t.to_string(), |n| n.display_name())));
        }
    }
    let candidates: Vec<String> = eligible.iter().filter(|n| Some(n.as_str()) != here && to.is_none_or(|t| t == *n)).cloned().collect();
    // As if it had no node, so placement finds it one; the rest of its stack stays where it is.
    let mut c = s.clone();
    c.workloads.get_mut(id).expect("found").node_id = None;
    let p = place_minding(&c, &w.stack, &st.services, &candidates, &st.nodes, st.volumes.values().map(|v| v.storage.as_str()), sick)?;
    p.get(id).cloned().ok_or_else(|| format!("no node can take {id}"))
}

/// Where a drain of `node` moves its workloads now (each placed as a deploy would, on `eligible`), and why each one
/// that stays, stays: pinned or with its data on the node (move it by hand, forced), or nowhere to go yet (tried
/// again each round).
pub fn drain_plan(s: &ClusterState, node: &str, eligible: &[String], sick: &Sick) -> crate::recovery::Plan {
    // Recovery moves a stack whole or not at all; a drain moves each workload that can go, so one with nowhere to go
    // is kept where it is and the rest of its stack planned again without it.
    let mut keep: BTreeMap<String, String> = BTreeMap::new();
    let mut p = loop {
        let p = crate::recovery::plan_keeping(s, Some(node), eligible, sick, &keep);
        let stuck: Vec<(String, String)> = p.left.iter().filter(|(id, why)| !keep.contains_key(*id) && why.starts_with("no node can take it")).map(|(id, why)| (id.clone(), why.clone())).collect();
        if stuck.is_empty() {
            break p;
        }
        keep.extend(stuck);
    };
    for (id, why) in p.left.iter_mut() {
        match s.workloads.get(id).map(|w| s.recovery_kind(w)) {
            Some(crate::state::RecoveryKind::Pinned) => *why = "pinned (x-freightdock ha: false): it stays; move it by hand, forced, to take it off".into(),
            Some(crate::state::RecoveryKind::LocalData) => *why = "its volumes are on its node: it stays; move it by hand, forced, to leave them behind".into(),
            _ => {}
        }
    }
    p
}

/// The volumes for one writer `node` holds and may let go: no workload placed there to run uses one, and nothing of
/// the volume's stack runs there that may (a container the state no longer holds is counted as using it).
pub fn releasable(s: &ClusterState, node: &str, actual: &[WorkloadState]) -> Vec<String> {
    let up = |a: &WorkloadState| matches!(a.state.as_str(), "running" | "restarting" | "paused" | "removing" | "created");
    s.leases
        .iter()
        .filter(|(_, l)| l.node_id == node)
        .filter(|(vol, _)| {
            let Some((stack, name)) = vol.split_once('/') else { return true };
            let wanted = s.volume_users(stack, name).any(|w| w.node_id.as_deref() == Some(node) && s.should_run(w));
            let running = actual.iter().filter(|a| up(a) && a.workload_id.starts_with(&format!("{stack}."))).any(|a| s.workloads.get(&a.workload_id).is_none_or(|w| w.spec.volumes.iter().any(|v| v.split(':').next() == Some(name))));
            !wanted && !running
        })
        .map(|(vol, _)| vol.clone())
        .collect()
}

/// How soon a workload is acted on again: its restart policy's delay (`delay_ms`, 5s by default) after one action,
/// doubling for each one in a row, to 5 minutes (or the delay, when longer), so a container that dies at once is not
/// started again in a tight loop.
pub fn backoff(in_a_row: u32, delay_ms: u64) -> Duration {
    let base = Duration::from_millis(delay_ms);
    base.saturating_mul(1 << in_a_row.min(16)).min(Duration::from_secs(300).max(base))
}

/// Whether a workload may be run again by the attempts the state keeps for it (any manager's): not for a spec it
/// spent its attempts on, and not before its backoff after the last. A new spec, or none counted, may.
pub fn may_run(a: Option<crate::state::Attempts>, generation: u64, r: &crate::state::Restart, now: crate::state::Ms) -> bool {
    a.filter(|a| a.generation == generation).is_none_or(|a| (r.max_attempts == 0 || a.runs <= r.max_attempts) && now - a.at >= backoff(a.runs.saturating_sub(1), r.delay_ms).as_millis() as i64)
}

/// Whether the attempts kept for a workload as wanted may be cleared: its restart window passed since the last.
pub fn settles(a: Option<crate::state::Attempts>, r: &crate::state::Restart, now: crate::state::Ms) -> bool {
    a.is_some_and(|a| now - a.at >= r.window_ms as i64)
}

/// What an action is paced by: the workload's own runs and stops, but a removal by the node it is on, so the old
/// copy of a moved workload goes at once however often the new one was run.
fn pace_key(node: &str, id: &str, op: &Op) -> String {
    if matches!(op, Op::RemoveContainer { .. }) { format!("remove:{node}:{id}") } else { id.to_string() }
}

/// What this manager did lately per workload, in memory only: when, how many times in a row, for which generation.
#[derive(Default)]
pub struct Paced(Mutex<HashMap<String, (Instant, u32, u64)>>);

impl Paced {
    /// Whether the workload may be acted on now for `generation`: its backoff passed and its attempts not spent. A new
    /// generation (a deploy) is tried at once.
    fn ready(&self, id: &str, generation: u64, r: &crate::state::Restart) -> bool {
        self.0.lock().expect("paced lock").get(id).is_none_or(|(at, n, g)| *g != generation || ((r.max_attempts == 0 || *n <= r.max_attempts) && at.elapsed() >= backoff(n.saturating_sub(1), r.delay_ms)))
    }

    fn acted(&self, id: &str, generation: u64) {
        let mut g = self.0.lock().expect("paced lock");
        let e = g.entry(id.to_string()).or_insert((Instant::now(), 0, generation));
        *e = (Instant::now(), if e.2 == generation { e.1.saturating_add(1) } else { 1 }, generation);
    }

    /// The workload is as wanted: once it has been so for `window_ms` since it was last acted on (its restart
    /// policy's window), its next action starts the count again. One that dies within the window still counts.
    fn settled(&self, id: &str, window_ms: u64) {
        let mut g = self.0.lock().expect("paced lock");
        if g.get(id).is_some_and(|(at, ..)| at.elapsed() >= Duration::from_millis(window_ms)) {
            g.remove(id);
        }
    }
}

impl Manager {
    /// One round of the reconcile, for the nodes connected here. Run every second by `housekeeping`.
    pub async fn reconcile(&self) {
        let reports = self.sessions.fresh_reports();
        if reports.is_empty() {
            return;
        }
        let mut todo = vec![];
        let mut release = vec![];
        let mut gone = vec![];
        let mut came = vec![];
        let mut settle = vec![];
        let now = now_ms();
        self.store.read(|s| {
            let busy = s.busy_workloads();
            for (node, actual) in &reports {
                // Nothing runs on a node anywhere in fencing (G6); its worker refuses runs too.
                if s.nodes.get(node).is_none_or(|n| n.fencing.state != crate::state::FenceState::None) {
                    continue;
                }
                release.extend(releasable(s, node, actual).into_iter().map(|v| (node.clone(), v)));
                gone.extend(left(s, node, actual).into_iter().map(|w| (node.clone(), w)));
                came.extend(arrived(s, node, actual).into_iter().map(|w| (node.clone(), w)));
                let ops = reconcile(s, node, actual, &busy, now);
                for w in s.workloads_on(node) {
                    if !busy.contains(&w.id) && !ops.iter().any(|(id, _)| *id == w.id) {
                        self.paced.settled(&w.id, w.spec.restart.window_ms);
                        if settles(w.attempts, &w.spec.restart, now) {
                            settle.push(w.id.clone());
                        }
                    }
                }
                todo.extend(ops.into_iter().map(|(id, op)| {
                    let (generation, restart, attempts) = s.workloads.get(&id).map(|w| (w.generation, w.spec.restart, w.attempts)).unwrap_or_default();
                    // A volume for one writer is leased to the node before its workload runs there (G11).
                    let leases = if matches!(op, Op::RunContainer { .. }) { s.workloads.get(&id).map(|w| s.exclusive_volumes(w)).unwrap_or_default().into_iter().filter(|v| s.leases.get(v).is_none_or(|l| l.node_id != *node)).collect() } else { vec![] };
                    (node.clone(), id, op, leases, generation, restart, attempts)
                }));
            }
        });
        for id in settle {
            let _ = self.store.propose(Entry::WorkloadSettled { workload_id: id, at: now_ms() }).await;
        }
        for (node, id) in gone {
            match self.store.propose(Entry::WorkloadLeft { workload_id: id.clone(), node_id: node.clone(), at: now_ms() }).await {
                Ok(_) => tracing::info!(node = %node, workload = %id, "moved: its old copy is gone, it runs on its new node"),
                Err(e) => tracing::debug!(node = %node, workload = %id, "moved: not said: {e}"),
            }
        }
        for (node, id) in came {
            match self.store.propose(Entry::WorkloadArrived { workload_id: id.clone(), node_id: node.clone(), at: now_ms() }).await {
                Ok(_) => {
                    tracing::info!(node = %node, workload = %id, "moved live: it runs on its new node, its old copy goes");
                    self.events.push("workload_moved", Some(&node), format!("{id} runs here now; its old copy goes"));
                }
                Err(e) => tracing::debug!(node = %node, workload = %id, "moved live: not said: {e}"),
            }
        }
        for (node, volume) in release {
            match self.store.propose(Entry::LeaseReleased { volume: volume.clone(), node_id: node.clone(), at: now_ms() }).await {
                Ok(_) => tracing::info!(node = %node, volume = %volume, "storage: lease let go"),
                Err(e) => tracing::debug!(node = %node, volume = %volume, "storage: lease not let go: {e}"),
            }
        }
        // Stops and removals first: a run on one node may be waiting for a lease the other lets go once its own
        // container of the workload is gone.
        todo.sort_by_key(|(_, _, op, ..)| matches!(op, Op::RunContainer { .. }));
        'next: for (node, id, op, leases, generation, restart, attempts) in todo {
            // Its attempts count only against running it again; a stop or a removal is never held back by them.
            let paced = if matches!(op, Op::RunContainer { .. }) { restart } else { crate::state::Restart { max_attempts: 0, ..restart } };
            let key = pace_key(&node, &id, &op);
            if !self.paced.ready(&key, generation, &paced) {
                continue;
            }
            // A limit on its attempts counts on in the state, whichever manager ran it before.
            let counted = matches!(op, Op::RunContainer { .. }) && restart.max_attempts > 0;
            if counted && !may_run(attempts, generation, &restart, now_ms()) {
                continue;
            }
            // A run waiting for a lease is paced on its own, so it never holds back what the other node has to do.
            let waiting = format!("lease:{node}:{id}");
            if !leases.is_empty() && !self.paced.ready(&waiting, 0, &crate::state::Restart::default()) {
                continue;
            }
            for volume in leases {
                if let Err(e) = self.store.propose(Entry::LeaseTaken { volume: volume.clone(), node_id: node.clone(), at: now_ms() }).await {
                    let holder = self.store.read(|s| s.leases.get(&volume).map(|l| l.node_id.clone())).unwrap_or_default();
                    tracing::info!(node = %node, workload = %id, volume = %volume, holder = %holder, "storage: waits for the volume ({e})");
                    self.paced.acted(&waiting, 0);
                    continue 'next;
                }
            }
            self.paced.settled(&waiting, 0);
            self.paced.acted(&key, generation);
            if counted && let Err(e) = self.store.propose(Entry::WorkloadAttempted { workload_id: id.clone(), generation, at: now_ms() }).await {
                tracing::debug!(workload = %id, "reconcile: attempt not counted, not run: {e}");
                continue;
            }
            let now = now_ms();
            let what = match &op {
                Op::RunContainer { .. } => "run",
                Op::StopContainer { .. } => "stop",
                _ => "remove",
            };
            let c = CommandRecord { id: uuid::Uuid::new_v4().to_string(), node_id: node.clone(), op, config_version: self.store.read(|s| s.applied), created_at: now, deadline: now + 120_000, status: CommandStatus::Pending, message: String::new(), result_json: String::new(), updated_at: now };
            match self.store.propose(Entry::CommandCreated { command: c }).await {
                Ok(_) => tracing::info!(node = %node, workload = %id, "reconcile: {what}"),
                Err(e) => tracing::debug!(node = %node, workload = %id, "reconcile: {what} not sent: {e}"),
            }
        }
    }
}

/// An exposure as the CLI writes it (G10.5): `service:container_port=address:port`, `/udp` at the end for udp.
pub fn parse_exposure(s: &str) -> Option<crate::state::Exposure> {
    let (rest, protocol) = match s.rsplit_once('/') {
        Some((r, p @ ("tcp" | "udp"))) => (r, p),
        Some(_) => return None,
        None => (s, "tcp"),
    };
    let (inside, outside) = rest.split_once('=')?;
    let (service, cport) = inside.rsplit_once(':')?;
    let (address, port) = outside.rsplit_once(':')?;
    Some(crate::state::Exposure { service: service.to_string(), container_port: cport.parse().ok()?, protocol: protocol.to_string(), address: address.to_string(), port: port.parse().ok()? })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn an_exposure_is_written_service_port_equals_address_port() {
        let e = parse_exposure("web:80=192.0.2.10:443").unwrap();
        assert_eq!((e.service.as_str(), e.container_port, e.address.as_str(), e.port, e.protocol.as_str()), ("web", 80, "192.0.2.10", 443, "tcp"));
        assert_eq!(parse_exposure("dns:53=192.0.2.10:53/udp").unwrap().protocol, "udp");
        for bad in ["web:80", "web=192.0.2.10:443", "web:x=192.0.2.10:443", "web:80=192.0.2.10:443/sctp", "web:80=192.0.2.10"] {
            assert!(parse_exposure(bad).is_none(), "{bad}");
        }
    }
    use crate::state::Port;
    use crate::state::tests::{cluster, spec};

    pub(crate) fn state_with(nodes: &[&str]) -> ClusterState {
        let mut s = cluster();
        for n in nodes {
            s.nodes.insert(n.to_string(), crate::state::Node { id: n.to_string(), hostname: n.to_string(), cert_sha256: String::new(), prev_cert_sha256: None, enrolled_at: 0, report: None, reported_at: None, labels: Default::default(), fencing: Default::default(), recovered: false, overlay: None, draining: false });
        }
        s
    }

    fn deploy(s: &mut ClusterState, stack: &str, services: &BTreeMap<String, ServiceSpec>, placements: BTreeMap<String, String>) {
        let i = s.applied + 1;
        s.apply_at(i, &Entry::StackDeployed { name: stack.into(), compose: String::new(), services: services.clone(), placements, at: 1, nodes: vec![], exposures: None, volumes: Default::default(), options: Default::default(), stopped: false }).unwrap();
    }

    fn svc(list: &[(&str, ServiceSpec)]) -> BTreeMap<String, ServiceSpec> {
        list.iter().map(|(k, v)| (k.to_string(), v.clone())).collect()
    }

    fn published(image: &str, replicas: u32, host_port: u32) -> ServiceSpec {
        ServiceSpec { ports: vec![Port { host_port, container_port: 80, protocol: "tcp".into(), host_ip: String::new() }], ..spec(image, replicas) }
    }

    #[test]
    fn a_placement_refused_for_failing_storage_says_so() {
        let s = state_with(&["a"]);
        let e = place_minding(&s, "web", &svc(&[("x", spec("nginx", 1))]), &eligible(&["a"]), &[], ["nas"], &Sick::of_storage(vec![("a".to_string(), "nas".to_string())])).unwrap_err();
        assert!(e.ends_with("; left out: storage nas fails on a"), "{e}");
        assert!(place_minding(&s, "web", &svc(&[("x", spec("nginx", 1))]), &eligible(&["a"]), &[], ["other"], &Sick::of_storage(vec![("a".to_string(), "nas".to_string())])).is_ok());
    }

    /// Nodes a (a host that mounts everything), w1 (an unprivileged LXC) and old (a worker that says nothing), and a
    /// CephFS `ceph` and a shared directory `shared`.
    fn mounting() -> ClusterState {
        use crate::state::{NodeReport, Storage, StorageDriver};
        let mut s = state_with(&["a", "w1", "old"]);
        s.nodes.get_mut("a").unwrap().report = Some(NodeReport { mounts: Some(vec!["nfs".into(), "cephfs".into(), "smb".into()]), ..Default::default() });
        s.nodes.get_mut("w1").unwrap().report = Some(NodeReport { mounts: Some(vec![]), mounts_why: "it runs in a user namespace (an unprivileged container)".into(), ..Default::default() });
        s.nodes.get_mut("w1").unwrap().labels.insert("name".into(), "w1".into());
        s.nodes.get_mut("old").unwrap().report = Some(NodeReport::default());
        for (name, driver, source) in [("ceph", StorageDriver::Cephfs, "192.0.2.1:/"), ("shared", StorageDriver::Path, "/mnt/shared")] {
            s.storage.insert(name.into(), Storage { name: name.into(), driver, source: source.into(), options: String::new(), added_at: 0, ceph: None, password: None });
        }
        s
    }

    #[test]
    fn a_node_that_cannot_mount_a_storage_is_left_out_for_it_and_says_why() {
        let s = mounting();
        assert_eq!(unmountable(&s), vec![("w1".to_string(), "ceph".to_string())], "a path storage is never mounted; a worker that says nothing is tried");
        let e = place_minding(&s, "ntfy", &svc(&[("ntfy", spec("ntfy", 1))]), &eligible(&["w1"]), &[], ["ceph"], &Sick::of_storage(unmountable(&s))).unwrap_err();
        assert!(e.contains("w1 cannot mount storage ceph (cephfs): it runs in a user namespace (an unprivileged container)"), "{e}");
        let p = place_minding(&s, "ntfy", &svc(&[("ntfy", spec("ntfy", 1))]), &eligible(&["a", "w1"]), &[], ["ceph"], &Sick::of_storage(unmountable(&s))).unwrap();
        assert_eq!(p.values().collect::<Vec<_>>(), ["a"]);
        assert!(place_minding(&s, "ntfy", &svc(&[("ntfy", spec("ntfy", 1))]), &eligible(&["w1"]), &[], ["shared"], &Sick::of_storage(unmountable(&s))).is_ok());
    }

    #[test]
    fn two_volumes_never_share_or_nest_a_folder_on_one_storage() {
        use crate::state::{Access, StackVolume};
        let v = |st: &str, path: Option<&str>| StackVolume { storage: st.into(), access: Access::One, path: path.map(str::to_string) };
        let mut s = mounting();
        let had = [("data".to_string(), v("ceph", Some("ntfy/data")))].into();
        deploy_with(&mut s, "ntfy", had);
        let ok: BTreeMap<String, StackVolume> = [("d".to_string(), v("ceph", Some("ntfy/data2"))), ("e".to_string(), v("shared", Some("ntfy/data")))].into();
        assert!(folder_clash(&s, "web", &ok).is_none(), "another folder, or another storage");
        for (path, word) in [("ntfy/data", "ntfy/data"), ("ntfy", "inside"), ("ntfy/data/sub", "inside")] {
            let e = folder_clash(&s, "web", &[("d".to_string(), v("ceph", Some(path)))].into()).unwrap();
            assert!(e.contains("ntfy") && e.contains(word), "{path}: {e}");
        }
        assert!(folder_clash(&s, "ntfy", &[("data".to_string(), v("ceph", Some("ntfy/data")))].into()).is_none(), "a stack changed meets only itself");
        let both: BTreeMap<String, StackVolume> = [("a".to_string(), v("ceph", Some("x"))), ("b".to_string(), v("ceph", Some("x/y")))].into();
        assert!(folder_clash(&s, "web", &both).unwrap().contains("inside"), "two of one stack");
        let defaults: BTreeMap<String, StackVolume> = [("data".to_string(), v("ceph", None))].into();
        assert!(folder_clash(&s, "ntfy2", &defaults).is_none());
        assert!(folder_clash(&s, "x", &[("d".to_string(), v("ceph", Some("ntfy2/data")))].into()).is_none());
    }

    fn deploy_with(s: &mut ClusterState, stack: &str, volumes: BTreeMap<String, crate::state::StackVolume>) {
        let i = s.applied + 1;
        s.apply_at(i, &Entry::StackDeployed { name: stack.into(), compose: String::new(), services: Default::default(), placements: Default::default(), at: 1, nodes: vec![], exposures: None, volumes, options: Default::default(), stopped: false }).unwrap();
    }

    #[test]
    fn a_node_whose_storage_fails_takes_no_new_workload_with_volumes_on_it() {
        let all = eligible(&["a", "b", "c"]);
        let sick = vec![("b".to_string(), "nas".to_string()), ("c".to_string(), "other".to_string())];
        assert_eq!(sound_for(&all, ["nas"], &sick), eligible(&["a", "c"]));
        assert_eq!(sound_for(&all, [], &sick), all, "a stack with no volumes on storage minds none");
    }

    fn eligible(n: &[&str]) -> Vec<String> {
        n.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn workloads_spread_over_the_least_loaded_nodes() {
        let s = state_with(&["a", "b", "c"]);
        let p = place(&s, "web", &svc(&[("x", spec("nginx", 4))]), &eligible(&["a", "b", "c"]), &[]).unwrap();
        let on: Vec<&str> = p.values().map(String::as_str).collect();
        assert_eq!(on, vec!["a", "b", "c", "a"]);
    }

    #[test]
    fn a_workload_already_placed_stays_and_counts() {
        let mut s = state_with(&["a", "b"]);
        let one = svc(&[("x", spec("nginx", 1))]);
        let p = place(&s, "web", &one, &eligible(&["a", "b"]), &[]).unwrap();
        deploy(&mut s, "web", &one, p);
        let two = svc(&[("x", spec("nginx", 2))]);
        let p = place(&s, "web", &two, &eligible(&["a", "b"]), &[]).unwrap();
        assert_eq!(p.len(), 1, "only the new one: {p:?}");
        assert_eq!(p["web.x.2"], "b");
    }

    #[test]
    fn a_published_port_holds_a_node_only_off_the_overlay() {
        let mut s = state_with(&["a", "b"]);
        // On the overlay the mesh answers the port and Docker binds nothing (G10.2): replicas may share a node.
        let p = place(&s, "web", &svc(&[("x", published("nginx", 3, 8080))]), &eligible(&["a"]), &[]).unwrap();
        assert_eq!(p.values().filter(|n| *n == "a").count(), 3, "{p:?}");
        // Off it (the range full) Docker publishes the port on the node, once.
        for n in 1..=254u8 {
            let name = format!("s{n}");
            s.stacks.insert(name.clone(), crate::state::Stack { id: 0, name, compose: String::new(), services: BTreeMap::new(), stopped: false, created_at: 0, updated_at: 0, net: Some(n), exposures: vec![], nodes: vec![] , volumes: Default::default(), options: Default::default() });
        }
        let p = place(&s, "web", &svc(&[("x", published("nginx", 2, 8080))]), &eligible(&["a", "b"]), &[]).unwrap();
        assert_ne!(p["web.x.1"], p["web.x.2"]);
        let e = place(&s, "web", &svc(&[("x", published("nginx", 3, 8080))]), &eligible(&["a", "b"]), &[]).unwrap_err();
        assert!(e.contains("web.x.3"), "{e}");
        assert!(place(&s, "web", &svc(&[("x", spec("nginx", 1))]), &[], &[]).unwrap_err().contains("none is connected"));
    }

    /// Nodes with labels and a size: (id, labels as k=v, cpus, memory in MiB).
    fn sized(nodes: &[(&str, &[&str], u32, u64)]) -> ClusterState {
        let mut s = state_with(&nodes.iter().map(|n| n.0).collect::<Vec<_>>());
        for (id, labels, cpus, mib) in nodes {
            let n = s.nodes.get_mut(*id).unwrap();
            n.labels = labels.iter().map(|l| l.split_once('=').map(|(k, v)| (k.to_string(), v.to_string())).unwrap()).collect();
            n.report = Some(crate::state::NodeReport { cpu_count: *cpus, memory_total_bytes: mib << 20, docker: true, ..Default::default() });
        }
        s
    }

    fn with(mut sp: ServiceSpec, f: impl FnOnce(&mut ServiceSpec)) -> ServiceSpec {
        f(&mut sp);
        sp
    }

    fn c(text: &str) -> crate::state::Constraint {
        crate::compose::constraint(text).unwrap()
    }

    #[test]
    fn constraints_require_and_exclude() {
        let s = sized(&[("a", &["ssd=true"], 4, 1024), ("b", &[], 4, 1024), ("c", &["ssd=true", "old=yes"], 4, 1024)]);
        let all = eligible(&["a", "b", "c"]);
        let sp = with(spec("db", 2), |x| x.placement.constraints = vec![c("node.labels.ssd==true"), c("node.labels.old!=yes")]);
        let p = place(&s, "st", &svc(&[("db", sp)]), &all, &[]).unwrap();
        assert!(p.values().all(|n| n == "a"), "only a has ssd and no old: {p:?}");
        let e = place(&s, "st", &svc(&[("x", with(spec("x", 1), |x| x.placement.constraints = vec![c("node.labels.gpu==yes")]))]), &all, &[]).unwrap_err();
        assert!(e.contains("none meets node.labels.gpu==yes"), "{e}");
    }

    #[test]
    fn two_replicas_land_on_one_node_only_when_nothing_else_will_do() {
        let s = sized(&[("a", &["ssd=true"], 4, 1024), ("b", &[], 4, 1024)]);
        let sp = with(spec("db", 2), |x| x.placement.constraints = vec![c("node.labels.ssd==true")]);
        let p = place(&s, "st", &svc(&[("db", sp)]), &eligible(&["a", "b"]), &[]).unwrap();
        assert_eq!((p["st.db.1"].as_str(), p["st.db.2"].as_str()), ("a", "a"));
    }

    #[test]
    fn preferences_come_first_and_replicas_spread_over_a_label() {
        let s = sized(&[("a", &["zone=1"], 4, 1024), ("b", &["zone=1", "fast=yes"], 4, 1024), ("c", &["zone=2"], 4, 1024)]);
        let all = eligible(&["a", "b", "c"]);
        let p = place(&s, "st", &svc(&[("w", with(spec("w", 1), |x| x.placement.prefer = vec![c("node.labels.fast==yes")]))]), &all, &[]).unwrap();
        assert_eq!(p["st.w.1"], "b");
        let p = place(&s, "st", &svc(&[("w", with(spec("w", 2), |x| x.placement.spread = vec!["zone".into()]))]), &all, &[]).unwrap();
        let zones: BTreeSet<&str> = p.values().map(|n| if n == "c" { "2" } else { "1" }).collect();
        assert_eq!(zones.len(), 2, "one per zone: {p:?}");
    }

    #[test]
    fn services_kept_apart_never_share_a_node_either_way() {
        let s = sized(&[("a", &[], 4, 1024), ("b", &[], 4, 1024), ("c", &[], 4, 1024)]);
        let all = eligible(&["a", "b", "c"]);
        let apart = |sp: ServiceSpec, from: &[&str]| with(sp, |x| x.placement.apart = from.iter().map(|f| f.to_string()).collect());
        let p = place(&s, "st", &svc(&[("db", spec("pg", 2)), ("cache", apart(spec("redis", 1), &["db"]))]), &all, &[]).unwrap();
        assert!(p["st.cache.1"] != p["st.db.1"] && p["st.cache.1"] != p["st.db.2"], "{p:?}");
        let p = place(&s, "st", &svc(&[("db", apart(spec("pg", 2), &["cache"])), ("cache", spec("redis", 1))]), &all, &[]).unwrap();
        assert!(p["st.cache.1"] != p["st.db.1"] && p["st.cache.1"] != p["st.db.2"], "named on the other side: {p:?}");
        let e = place(&s, "st", &svc(&[("db", spec("pg", 1)), ("cache", apart(spec("redis", 1), &["db"]))]), &eligible(&["a"]), &[]).unwrap_err();
        assert!(e.contains("st.db.1") && e.contains("kept apart from (cache)"), "names the one in the way: {e}");
        let mut s = s;
        let p = place(&s, "other", &svc(&[("pg", spec("pg", 1))]), &all, &[]).unwrap();
        deploy(&mut s, "other", &svc(&[("pg", spec("pg", 1))]), p.clone());
        let q = place(&s, "st", &svc(&[("x", apart(spec("x", 1), &["other/pg"]))]), &all, &[]).unwrap();
        assert_ne!(q["st.x.1"], p["other.pg.1"], "another stack's service too");
    }

    #[test]
    fn a_workload_left_on_a_node_that_no_longer_qualifies_is_placed_again() {
        let mut s = sized(&[("a", &["zone=1"], 4, 1024), ("b", &["zone=2"], 4, 1024)]);
        let all = eligible(&["a", "b"]);
        let one = svc(&[("x", with(spec("x", 1), |x| x.placement.constraints = vec![c("node.labels.zone==1")])), ("y", spec("y", 1))]);
        let p = place(&s, "st", &one, &all, &[]).unwrap();
        deploy(&mut s, "st", &one, p);
        assert!(replacements(&s, &all, &Sick::default()).is_empty(), "every workload where it may be");
        s.nodes.get_mut("a").unwrap().labels.insert("zone".into(), "2".into());
        s.nodes.get_mut("b").unwrap().labels.insert("zone".into(), "1".into());
        assert_eq!(replacements(&s, &all, &Sick::default()), vec![("st".to_string(), [("st.x.1".to_string(), "b".to_string())].into())], "x follows its label; y stays");
        s.nodes.get_mut("b").unwrap().labels.insert("zone".into(), "3".into());
        assert!(replacements(&s, &all, &Sick::default()).is_empty(), "nowhere to go: it stays where it is");
    }

    #[test]
    fn one_workload_with_nowhere_to_go_does_not_hold_back_the_others() {
        let mut s = sized(&[("a", &["zone=1"], 4, 1024), ("b", &["zone=2"], 4, 256)]);
        let all = eligible(&["a", "b"]);
        let zone1 = |sp: ServiceSpec| with(sp, |x| x.placement.constraints = vec![c("node.labels.zone==1")]);
        let big = with(zone1(spec("z", 1)), |x| x.placement.reserve = Resources { cpu_millis: 0, memory_bytes: 512 << 20 });
        let two = svc(&[("x", zone1(spec("x", 1))), ("z", big)]);
        let p = place(&s, "st", &two, &all, &[]).unwrap();
        deploy(&mut s, "st", &two, p);
        s.nodes.get_mut("a").unwrap().labels.insert("zone".into(), "2".into());
        s.nodes.get_mut("b").unwrap().labels.insert("zone".into(), "1".into());
        assert_eq!(replacements(&s, &all, &Sick::default()), vec![("st".to_string(), [("st.x.1".to_string(), "b".to_string())].into())], "z has no room on b and stays; x moves");
    }

    #[test]
    fn reservations_count_against_the_node_s_size() {
        let s = sized(&[("a", &[], 2, 1024), ("b", &[], 1, 512)]);
        let big = with(spec("x", 1), |x| x.placement.reserve = Resources { cpu_millis: 1500, memory_bytes: 0 });
        assert_eq!(place(&s, "st", &svc(&[("x", big.clone())]), &eligible(&["a", "b"]), &[]).unwrap()["st.x.1"], "a");
        let e = place(&s, "st", &svc(&[("x", with(big, |x| x.replicas = 2))]), &eligible(&["a", "b"]), &[]).unwrap_err();
        assert!(e.contains("room"), "{e}");
        let mem = with(spec("m", 3), |x| x.placement.reserve = Resources { cpu_millis: 0, memory_bytes: 512 << 20 });
        let p = place(&s, "st", &svc(&[("m", mem)]), &eligible(&["a", "b"]), &[]).unwrap();
        assert_eq!(p.values().filter(|n| *n == "a").count(), 2, "1 GiB holds two of 512 MiB: {p:?}");
    }

    #[test]
    fn a_workload_whose_node_no_longer_qualifies_is_moved_and_the_others_stay() {
        let mut s = sized(&[("a", &["ssd=true"], 4, 1024), ("b", &[], 4, 1024)]);
        let two = svc(&[("x", spec("x", 2))]);
        let p = place(&s, "st", &two, &eligible(&["a", "b"]), &[]).unwrap();
        deploy(&mut s, "st", &two, p);
        let only_ssd = svc(&[("x", with(spec("x", 2), |x| x.placement.constraints = vec![c("node.labels.ssd==true")]))]);
        let p = place(&s, "st", &only_ssd, &eligible(&["a", "b"]), &[]).unwrap();
        let on_b = s.workloads.values().find(|w| w.node_id.as_deref() == Some("b")).unwrap().id.clone();
        assert_eq!(p.len(), 1, "{p:?}");
        assert_eq!(p[&on_b], "a");
    }

    fn running(id: &str, generation: u64) -> WorkloadState {
        WorkloadState { workload_id: id.into(), state: "running".into(), generation, ..Default::default() }
    }

    fn placed(s: &mut ClusterState, services: &[(&str, ServiceSpec)]) {
        let services = svc(services);
        let p = place(s, "web", &services, &eligible(&["a"]), &[]).unwrap();
        deploy(s, "web", &services, p);
    }

    #[test]
    fn a_volume_on_storage_is_bound_from_it_and_its_lease_let_go_once_nothing_there_uses_it() {
        use crate::state::{Access, StackVolume, Storage, StorageDriver};
        let mut s = state_with(&["a", "b"]);
        let i = s.applied + 1;
        s.apply_at(i, &Entry::StorageAdded { storage: Storage { name: "nas".into(), driver: StorageDriver::Nfs, source: "192.0.2.50:/fd".into(), options: "vers=4.2".into(), added_at: 1, ceph: None, password: None } }).unwrap();
        let services = svc(&[("db", ServiceSpec { volumes: vec!["pg:/var/lib/pg".into(), "cache:/cache".into()], ..spec("postgres", 1) })]);
        let i = s.applied + 1;
        let volumes = [("pg".to_string(), StackVolume { storage: "nas".into(), access: Access::One, path: None })].into();
        s.apply_at(i, &Entry::StackDeployed { name: "app".into(), compose: String::new(), services, placements: [("app.db.1".to_string(), "a".to_string())].into(), at: 1, nodes: vec![], exposures: None, volumes, options: Default::default(), stopped: false }).unwrap();
        let ops = reconcile(&s, "a", &[], &BTreeSet::new(), 0);
        let Some((_, Op::RunContainer { storage, volumes, .. })) = ops.first() else { panic!("{ops:?}") };
        assert_eq!(storage.len(), 1, "only pg is on storage; cache is local");
        assert_eq!((storage[0].volume.as_str(), storage[0].dir.as_str(), storage[0].source.as_str(), storage[0].options.as_str()), ("pg", "app/pg", "192.0.2.50:/fd", "vers=4.2"));
        assert_eq!(volumes, &vec!["pg:/var/lib/pg".to_string(), "cache:/cache".to_string()], "as written: the worker binds it");
        assert_eq!(s.exclusive_volumes(&s.workloads["app.db.1"]), vec!["app/pg".to_string()]);

        let i = s.applied + 1;
        s.apply_at(i, &Entry::LeaseTaken { volume: "app/pg".into(), node_id: "a".into(), at: 2 }).unwrap();
        assert!(releasable(&s, "a", &[]).is_empty(), "placed here and to run: kept");
        assert!(releasable(&s, "a", &[running("app.db.1", 1)]).is_empty());
        s.workloads.get_mut("app.db.1").unwrap().node_id = Some("b".into());
        assert!(releasable(&s, "a", &[running("app.db.1", 1)]).is_empty(), "moved away but its container still runs here: kept");
        assert_eq!(releasable(&s, "a", &[WorkloadState { state: "exited".into(), ..running("app.db.1", 1) }]), vec!["app/pg".to_string()], "stopped here: let go");
        assert_eq!(releasable(&s, "a", &[]), vec!["app/pg".to_string()]);
        assert!(releasable(&s, "b", &[]).is_empty(), "b holds nothing");
        s.workloads.remove("app.db.1");
        assert!(releasable(&s, "a", &[running("app.db.1", 1)]).is_empty(), "its stack's container still runs, though the state forgot it");
    }

    #[test]
    fn the_attempts_kept_in_the_state_hold_a_run_back_whichever_manager_acts() {
        use crate::state::{Attempts, Restart, RestartWhen};
        let r = Restart { condition: RestartWhen::OnFailure, delay_ms: 5_000, max_attempts: 2, window_ms: 10_000 };
        let at = |runs, at| Some(Attempts { generation: 3, runs, at });
        assert!(may_run(None, 3, &r, 0), "never tried");
        assert!(may_run(at(1, 0), 3, &r, 5_000), "the first again after its delay");
        assert!(!may_run(at(1, 0), 3, &r, 4_999), "not before");
        assert!(may_run(at(2, 0), 3, &r, 10_000), "the second again after twice the delay");
        assert!(!may_run(at(2, 0), 3, &r, 9_999));
        assert!(!may_run(at(3, 0), 3, &r, 1 << 40), "first run and two attempts: spent");
        assert!(may_run(at(3, 0), 4, &r, 0), "a new spec is tried at once");
        assert!(may_run(at(9, 0), 3, &Restart { max_attempts: 0, ..r }, 1 << 40), "no limit");
        assert!(settles(at(3, 0), &r, 10_000) && !settles(at(3, 0), &r, 9_999) && !settles(None, &r, 1 << 40));
    }

    #[test]
    fn a_live_move_runs_the_new_copy_at_once_and_removes_the_old_once_the_new_runs() {
        let mut s = state_with(&["a", "b"]);
        deploy(&mut s, "web", &svc(&[("x", spec("nginx", 1))]), BTreeMap::from([("web.x.1".to_string(), "a".to_string())]));
        let g = s.workloads["web.x.1"].generation;
        let i = s.applied + 1;
        s.apply_at(i, &Entry::WorkloadsMoved { moves: [("web.x.1".to_string(), "b".to_string())].into(), force: false, at: 2 }).unwrap();
        assert!(matches!(reconcile(&s, "b", &[], &BTreeSet::new(), 0)[..], [(_, Op::RunContainer { .. })]), "no wait for a");
        assert!(reconcile(&s, "a", &[running("web.x.1", g)], &BTreeSet::new(), 0).is_empty(), "a keeps serving it meanwhile");

        assert!(arrived(&s, "b", &[]).is_empty());
        assert!(arrived(&s, "b", &[WorkloadState { state: "created".into(), ..running("web.x.1", g) }]).is_empty(), "made is not running");
        assert!(arrived(&s, "b", &[running("web.x.1", g - 1)]).is_empty(), "a copy of an older spec is not it");
        assert!(arrived(&s, "a", &[running("web.x.1", g)]).is_empty(), "a is the node it leaves");
        assert_eq!(arrived(&s, "b", &[running("web.x.1", g)]), vec!["web.x.1".to_string()]);

        let i = s.applied + 1;
        s.apply_at(i, &Entry::WorkloadArrived { workload_id: "web.x.1".into(), node_id: "b".into(), at: 3 }).unwrap();
        assert!(arrived(&s, "b", &[running("web.x.1", g)]).is_empty(), "said once");
        let until = 3 + crate::state::RETIRE_MS;
        assert!(reconcile(&s, "a", &[running("web.x.1", g)], &BTreeSet::new(), until - 1).is_empty(), "sent nothing new, the old copy finishes what it was sent");
        assert!(matches!(reconcile(&s, "a", &[running("web.x.1", g)], &BTreeSet::new(), until)[..], [(_, Op::StopContainer { timeout_s: 0, .. })]), "then it is stopped, given its stop grace");
        let exited = WorkloadState { state: "exited".into(), ..running("web.x.1", g) };
        assert!(matches!(reconcile(&s, "a", std::slice::from_ref(&exited), &BTreeSet::new(), until)[..], [(_, Op::RemoveContainer { .. })]), "and removed once stopped");
        assert!(left(&s, "a", &[running("web.x.1", g)]).is_empty());
        assert_eq!(left(&s, "a", &[exited]), vec!["web.x.1".to_string()], "gone enough: said, so its stack's network may go");
        assert!(reconcile(&s, "b", &[running("web.x.1", g)], &BTreeSet::new(), until).is_empty(), "the new copy is left alone");
    }

    #[test]
    fn a_live_move_back_onto_the_node_its_old_copy_retires_from_runs_a_new_copy_there() {
        let mut s = state_with(&["a", "b"]);
        deploy(&mut s, "web", &svc(&[("x", spec("nginx", 1))]), BTreeMap::from([("web.x.1".to_string(), "a".to_string())]));
        let g = s.workloads["web.x.1"].generation;
        let mut i = s.applied;
        let mut apply = |s: &mut ClusterState, e: Entry| {
            i += 1;
            s.apply_at(i, &e).unwrap();
        };
        apply(&mut s, Entry::WorkloadsMoved { moves: [("web.x.1".to_string(), "b".to_string())].into(), force: false, at: 2 });
        apply(&mut s, Entry::WorkloadArrived { workload_id: "web.x.1".into(), node_id: "b".into(), at: 3 });
        apply(&mut s, Entry::WorkloadsMoved { moves: [("web.x.1".to_string(), "a".to_string())].into(), force: false, at: 4 });
        let stopping = running("web.x.1", g);
        assert!(arrived(&s, "a", std::slice::from_ref(&stopping)).is_empty(), "the copy still there may be stopping: it is not the one to serve");
        assert!(matches!(reconcile(&s, "a", std::slice::from_ref(&stopping), &BTreeSet::new(), 4)[..], [(_, Op::StopContainer { .. })]), "b serves meanwhile, so it is stopped at once");
        let exited = WorkloadState { state: "exited".into(), ..running("web.x.1", g) };
        assert!(matches!(reconcile(&s, "a", std::slice::from_ref(&exited), &BTreeSet::new(), 4)[..], [(_, Op::RemoveContainer { .. })]));
        assert_eq!(left(&s, "a", &[]), vec!["web.x.1".to_string()]);
        apply(&mut s, Entry::WorkloadLeft { workload_id: "web.x.1".into(), node_id: "a".into(), at: 5 });
        assert!(matches!(reconcile(&s, "a", &[], &BTreeSet::new(), 5)[..], [(_, Op::RunContainer { .. })]), "then a new copy");
        assert_eq!(arrived(&s, "a", &[running("web.x.1", g)]), vec!["web.x.1".to_string()]);
        assert!(reconcile(&s, "b", &[running("web.x.1", g)], &BTreeSet::new(), 5).is_empty(), "b serves until then");
    }

    #[test]
    fn a_move_goes_where_placement_would_put_it_and_never_where_it_would_be_moved_away_from() {
        let mut s = state_with(&["a", "b", "c"]);
        s.nodes.get_mut("c").unwrap().labels.insert("disk".into(), "ssd".into());
        let mut web = spec("nginx", 1);
        web.placement.constraints = vec![crate::state::Constraint { field: "node.labels.disk".into(), equal: false, value: "hdd".into() }];
        deploy(&mut s, "web", &svc(&[("x", web), ("y", spec("redis", 1))]), BTreeMap::from([("web.x.1".to_string(), "a".to_string()), ("web.y.1".to_string(), "b".to_string())]));
        let all = eligible(&["a", "b", "c"]);
        assert_eq!(move_target(&s, "web.x.1", None, &all, &Sick::default()), Ok("c".to_string()), "not a, which it leaves; c holds the fewest");
        assert_eq!(move_target(&s, "web.x.1", Some("b"), &all, &Sick::default()), Ok("b".to_string()));
        assert!(move_target(&s, "web.x.1", Some("a"), &all, &Sick::default()).unwrap_err().contains("already"), "it is there");
        assert!(move_target(&s, "web.x.1", Some("b"), &eligible(&["a", "c"]), &Sick::default()).unwrap_err().contains("takes no workloads now"), "b may take nothing now");
        s.nodes.get_mut("b").unwrap().labels.insert("disk".into(), "hdd".into());
        assert!(move_target(&s, "web.x.1", Some("b"), &all, &Sick::default()).unwrap_err().contains("none meets"), "b would be left again at once");
        assert!(move_target(&s, "web.z.1", None, &all, &Sick::default()).is_err());
    }

    #[test]
    fn removing_the_old_copy_is_never_held_back_by_the_new_copy_s_runs() {
        let p = Paced::default();
        let r = crate::state::Restart::default();
        let run = Op::RunContainer { workload_id: "w".into(), image: "x".into(), name: "w".into(), command: vec![], env: Default::default(), labels: Default::default(), generation: 1, ports: vec![], volumes: vec![], limits: Default::default(), net: None, storage: vec![] };
        let remove = Op::RemoveContainer { workload_id: "w".into() };
        for _ in 0..4 {
            p.acted(&pace_key("b", "w", &run), 1);
        }
        assert!(!p.ready(&pace_key("b", "w", &run), 1, &r), "runs in a row back off");
        assert!(p.ready(&pace_key("a", "w", &remove), 1, &r), "the old node's copy goes at once");
        p.acted(&pace_key("a", "w", &remove), 1);
        assert!(!p.ready(&pace_key("a", "w", &remove), 1, &r), "a removal that keeps failing backs off on its own");
    }

    #[test]
    fn a_drain_moves_each_workload_that_can_go_though_another_of_its_stack_cannot() {
        let mut s = state_with(&["a", "b"]);
        s.nodes.get_mut("a").unwrap().labels.insert("name".into(), "a".into());
        let mut client = spec("curl", 1);
        client.placement.constraints = vec![crate::state::Constraint { field: "node.labels.name".into(), equal: true, value: "a".into() }];
        deploy(&mut s, "web", &svc(&[("x", spec("nginx", 1)), ("client", client)]), BTreeMap::from([("web.x.1".to_string(), "a".to_string()), ("web.client.1".to_string(), "a".to_string())]));
        let p = drain_plan(&s, "a", &eligible(&["b"]), &Sick::default());
        assert_eq!(p.moves, BTreeMap::from([("web.x.1".to_string(), "b".to_string())]), "{p:?}");
        assert!(p.left["web.client.1"].contains("none meets node.labels.name==a"), "{:?}", p.left);
    }

    #[test]
    fn a_drain_moves_what_may_move_off_its_node_live_and_says_why_the_rest_stays() {
        let mut s = state_with(&["a", "b"]);
        let cache = ServiceSpec { volumes: vec!["cache:/cache".into()], ..spec("redis", 1) };
        deploy(&mut s, "web", &svc(&[("x", spec("nginx", 2)), ("c", cache)]), BTreeMap::from([("web.x.1".to_string(), "a".to_string()), ("web.x.2".to_string(), "b".to_string()), ("web.c.1".to_string(), "a".to_string())]));
        let i = s.applied + 1;
        s.apply_at(i, &Entry::NodeDrain { node_id: "a".into(), draining: true, at: 2 }).unwrap();
        let p = drain_plan(&s, "a", &eligible(&["b"]), &Sick::default());
        assert_eq!(p.moves, BTreeMap::from([("web.x.1".to_string(), "b".to_string())]));
        assert!(p.left["web.c.1"].contains("volumes are on its node"), "{:?}", p.left);
        let i = s.applied + 1;
        s.apply_at(i, &Entry::WorkloadsMoved { moves: p.moves, force: false, at: 3 }).unwrap();
        let p = drain_plan(&s, "a", &eligible(&["b"]), &Sick::default());
        assert!(p.moves.is_empty(), "nothing more to move: {p:?}");
        assert_eq!(p.left.keys().collect::<Vec<_>>(), ["web.c.1"]);
    }

    #[test]
    fn a_moved_workload_runs_on_its_new_node_once_its_old_copy_is_gone() {
        let mut s = state_with(&["a", "b"]);
        let one = svc(&[("x", spec("nginx", 1))]);
        deploy(&mut s, "web", &one, BTreeMap::from([("web.x.1".to_string(), "a".to_string())]));
        let i = s.applied + 1;
        s.apply_at(i, &Entry::StackPlaced { name: "web".into(), placements: [("web.x.1".to_string(), "b".to_string())].into(), at: 2 }).unwrap();
        assert!(reconcile(&s, "b", &[], &BTreeSet::new(), 0).is_empty(), "the old copy may still run on a");
        assert!(matches!(reconcile(&s, "a", &[running("web.x.1", 1)], &BTreeSet::new(), 0)[..], [(_, Op::RemoveContainer { .. })]));
        assert!(left(&s, "a", &[running("web.x.1", 1)]).is_empty(), "still there");
        assert!(left(&s, "a", &[WorkloadState { state: "removing".into(), ..running("web.x.1", 1) }]).is_empty());
        assert_eq!(left(&s, "a", &[WorkloadState { state: "exited".into(), ..running("web.x.1", 1) }]), vec!["web.x.1".to_string()], "stopped is gone enough");
        assert_eq!(left(&s, "a", &[]), vec!["web.x.1".to_string()]);
        assert!(left(&s, "b", &[]).is_empty(), "b left nothing");
        let i = s.applied + 1;
        s.apply_at(i, &Entry::WorkloadLeft { workload_id: "web.x.1".into(), node_id: "a".into(), at: 3 }).unwrap();
        assert!(matches!(reconcile(&s, "b", &[], &BTreeSet::new(), 0)[..], [(_, Op::RunContainer { .. })]));
    }

    #[test]
    fn a_stack_runs_only_on_the_nodes_chosen_for_it_and_moves_onto_them() {
        let mut s = state_with(&["a", "b", "c"]);
        let two = svc(&[("x", spec("nginx", 2))]);
        let p = place(&s, "web", &two, &eligible(&["a", "b", "c"]), &eligible(&["c"])).unwrap();
        assert_eq!(p.values().collect::<Vec<_>>(), vec!["c", "c"], "only c, though a and b are free");
        let p = place(&s, "web", &two, &eligible(&["a", "b", "c"]), &[]).unwrap();
        deploy(&mut s, "web", &two, p);
        let moved = place(&s, "web", &two, &eligible(&["a", "b", "c"]), &eligible(&["b"])).unwrap();
        assert_eq!(moved, BTreeMap::from([("web.x.1".to_string(), "b".to_string())]), "chosen again: the one on a moves onto b, the one on b stays");
        let e = place(&s, "web", &two, &eligible(&["a", "b"]), &eligible(&["c"])).unwrap_err();
        assert!(e.contains("none of the nodes chosen for it can take it now"), "{e}");
    }

    #[test]
    fn docker_publishes_no_port_not_even_the_ui_s() {
        let mut s = state_with(&["a"]);
        placed(&mut s, &[("x", published("nginx", 1, 8080))]);
        let ports = |s: &ClusterState| match &reconcile(s, "a", &[], &BTreeSet::new(), 0)[..] {
            [(_, Op::RunContainer { ports, .. })] => ports.clone(),
            o => panic!("{o:?}"),
        };
        assert!(ports(&s).is_empty(), "a user's stack is reached on the pool or not at all, never on a node's own address");
        let ui = svc(&[(crate::ui::SERVICE, crate::ui::spec("freightdock:x"))]);
        let mut s = state_with(&["a"]);
        let p = place(&s, crate::ui::STACK, &ui, &eligible(&["a"]), &[]).unwrap();
        deploy(&mut s, crate::ui::STACK, &ui, p);
        assert!(ports(&s).is_empty(), "the UI is reached on the pool too");
    }

    #[test]
    fn a_missing_stopped_or_old_container_is_run() {
        let mut s = state_with(&["a"]);
        placed(&mut s, &[("x", spec("nginx", 1))]);
        let g = s.workloads["web.x.1"].generation;
        let ops = |actual: &[WorkloadState]| reconcile(&s, "a", actual, &BTreeSet::new(), 0);
        assert!(matches!(ops(&[])[..], [(_, Op::RunContainer { .. })]), "missing");
        assert!(ops(&[running("web.x.1", g)]).is_empty(), "as wanted");
        let exited = WorkloadState { state: "exited".into(), ..running("web.x.1", g) };
        assert!(matches!(ops(&[exited])[..], [(_, Op::RunContainer { .. })]), "died");
        match &ops(&[running("web.x.1", g - 1)])[..] {
            [(_, Op::RunContainer { generation, name, labels, .. })] => {
                assert_eq!(*generation, g, "an old spec's container is made again");
                assert_eq!(name, "web-x-1");
                assert_eq!(labels["io.freightdock.stack"], "web");
            }
            o => panic!("{o:?}"),
        }
        assert!(reconcile(&s, "a", &[], &BTreeSet::from(["web.x.1".to_string()]), 0).is_empty(), "busy");
    }

    #[test]
    fn an_exited_container_is_run_again_as_its_restart_policy_says() {
        use crate::state::{Restart, RestartWhen};
        let exited = |code: i32, g: u64| WorkloadState { state: "exited".into(), exit_code: code, ..running("web.x.1", g) };
        for (when, ok, failed) in [(RestartWhen::Any, true, true), (RestartWhen::OnFailure, false, true), (RestartWhen::Never, false, false)] {
            let mut s = state_with(&["a"]);
            placed(&mut s, &[("x", ServiceSpec { restart: Restart { condition: when, ..Restart::default() }, ..spec("nginx", 1) })]);
            let g = s.workloads["web.x.1"].generation;
            assert_eq!(!reconcile(&s, "a", &[exited(0, g)], &BTreeSet::new(), 0).is_empty(), ok, "{when:?} after exit 0");
            assert_eq!(!reconcile(&s, "a", &[exited(1, g)], &BTreeSet::new(), 0).is_empty(), failed, "{when:?} after exit 1");
            assert!(!reconcile(&s, "a", &[exited(0, g + 1)], &BTreeSet::new(), 0).is_empty(), "{when:?}: a new spec runs whatever the last one did");
            assert!(!reconcile(&s, "a", &[], &BTreeSet::new(), 0).is_empty(), "{when:?}: a missing one is run");
        }
    }

    #[test]
    fn the_backoff_starts_at_the_policy_s_delay_and_stops_at_its_attempts() {
        assert_eq!(backoff(0, 2000), Duration::from_secs(2));
        assert_eq!(backoff(3, 2000), Duration::from_secs(16));
        assert_eq!(backoff(20, 2000), Duration::from_secs(300), "at most five minutes");
        assert_eq!(backoff(20, 600_000), Duration::from_secs(600), "or the delay itself when it is longer");
        let p = Paced::default();
        let r = crate::state::Restart { max_attempts: 2, delay_ms: 0, ..Default::default() };
        assert!(p.ready("w", 1, &r));
        p.acted("w", 1);
        p.acted("w", 1);
        assert!(p.ready("w", 1, &r), "run, then one attempt again: one more");
        p.acted("w", 1);
        assert!(!p.ready("w", 1, &r), "run, then two attempts again: spent");
        assert!(p.ready("w", 2, &r), "a new spec is tried whatever the last one did");
        p.settled("w", 0);
        assert!(p.ready("w", 1, &r), "settled: counted again from none");
        p.acted("w", 1);
        p.acted("w", 1);
        p.settled("w", 60_000);
        assert!(!p.ready("w", 1, &crate::state::Restart { max_attempts: 1, ..r }), "not settled before its window passed");
    }

    #[test]
    fn a_running_container_off_its_overlay_address_is_made_again_and_one_that_says_nothing_is_left() {
        let mut s = state_with(&["a"]);
        placed(&mut s, &[("x", spec("nginx", 1))]);
        let (at, g) = (s.address("web.x.1").unwrap(), s.workloads["web.x.1"].generation);
        let w = |addresses: &[&str]| WorkloadState { addresses: addresses.iter().map(|a| a.to_string()).collect(), ..running("web.x.1", g) };
        assert!(reconcile(&s, "a", &[w(&[&at])], &BTreeSet::new(), 0).is_empty(), "on its address");
        assert!(reconcile(&s, "a", &[w(&[])], &BTreeSet::new(), 0).is_empty(), "a worker that does not report addresses: nothing to go on");
        let ops = reconcile(&s, "a", &[w(&["172.17.0.3"])], &BTreeSet::new(), 0);
        assert!(matches!(&ops[..], [(_, Op::RunContainer { net: Some(n), .. })] if n.address == at), "made before the overlay: made again on it: {ops:?}");
    }

    #[test]
    fn a_run_puts_the_workload_on_its_stack_s_network_with_its_address_and_the_stack_s_names() {
        let mut s = state_with(&["a"]);
        placed(&mut s, &[("x", spec("nginx", 2)), ("db", spec("pg", 1))]);
        let ops = reconcile(&s, "a", &[], &BTreeSet::new(), 0);
        let net = ops.iter().find_map(|(_, o)| match o {
            Op::RunContainer { workload_id, net, .. } if workload_id == "web.x.1" => net.clone(),
            _ => None,
        });
        let net = net.expect("on the overlay");
        assert_eq!((net.stack.as_str(), Some(net.address.clone())), ("web", s.address("web.x.1")));
        let db = s.address("web.db.1").unwrap();
        let x2 = s.address("web.x.2").unwrap();
        assert!(net.hosts.contains(&format!("db:{db}")) && net.hosts.contains(&format!("x:{x2}")), "{:?}", net.hosts);
        assert!(net.hosts.contains(&format!("x-2:{x2}")) && net.hosts.contains(&format!("db-1:{db}")), "and each replica by itself: {:?}", net.hosts);
    }

    #[test]
    fn a_stopped_stack_s_running_container_is_stopped() {
        let mut s = state_with(&["a"]);
        placed(&mut s, &[("x", spec("nginx", 1))]);
        let g = s.workloads["web.x.1"].generation;
        let i = s.applied + 1;
        s.apply_at(i, &Entry::StackStopped { name: "web".into(), stopped: true, at: 2 }).unwrap();
        assert!(matches!(reconcile(&s, "a", &[running("web.x.1", g)], &BTreeSet::new(), 0)[..], [(_, Op::StopContainer { .. })]));
        assert!(reconcile(&s, "a", &[], &BTreeSet::new(), 0).is_empty(), "nothing to stop");
    }

    #[test]
    fn a_stack_container_the_state_does_not_hold_is_removed_and_others_are_left() {
        let s = state_with(&["a"]);
        let ops = reconcile(&s, "a", &[running("gone.x.1", 3), running("by-hand", 0)], &BTreeSet::new(), 0);
        assert_eq!(ops.len(), 1);
        assert!(matches!(&ops[0], (id, Op::RemoveContainer { .. }) if id == "gone.x.1"));
        assert!(is_stack_workload("web.api_1.12"));
        assert!(!is_stack_workload("web.api.x") && !is_stack_workload("a.b") && !is_stack_workload("a.b.c.1"));
    }

    #[test]
    fn the_backoff_doubles_to_five_minutes() {
        assert_eq!(backoff(0, 5000), Duration::from_secs(5));
        assert_eq!(backoff(1, 5000), Duration::from_secs(10));
        assert_eq!(backoff(30, 5000), Duration::from_secs(300));
    }

    /// A failed or finished run of `image` on `node`, at `at`.
    fn ran(id: &str, node: &str, image: &str, status: crate::state::CommandStatus, message: &str, at: crate::state::Ms) -> crate::state::CommandRecord {
        let op = Op::RunContainer { workload_id: "st.x.1".into(), image: image.into(), name: String::new(), command: vec![], env: Default::default(), labels: Default::default(), generation: 1, ports: vec![], volumes: vec![], limits: Default::default(), net: None, storage: vec![] };
        crate::state::CommandRecord { op, status, message: message.into(), created_at: at, updated_at: at, ..crate::state::tests::command(id, node) }
    }

    #[test]
    fn a_node_whose_last_run_of_an_image_could_not_pull_it_cannot_get_it() {
        use crate::state::CommandStatus::{Failed, Succeeded};
        let mut s = state_with(&["a", "b", "c"]);
        for c in [
            ran("1", "a", "ui:44", Failed, "pulling ui:44: pull access denied for ui", 10),
            ran("2", "b", "ui:44", Failed, "pulling ui:44: pull access denied for ui", 10),
            ran("3", "b", "ui:44", Succeeded, "running", 20),
            ran("4", "c", "nginx", Failed, "the network web is for 192.0.2.0/24, not 198.51.100.0/24", 10),
        ] {
            s.commands.insert(c.id.clone(), c);
        }
        assert_eq!(unpullable(&s), vec![("a".to_string(), "ui:44".to_string())], "b pulled it after all; c failed for another reason");
    }

    #[test]
    fn a_node_that_cannot_get_a_service_s_image_is_no_candidate_for_it() {
        let s = state_with(&["a", "b"]);
        let no = vec![("a".to_string(), "docker.io/library/nginx".to_string())];
        let p = place_with(&s, "web", &svc(&[("x", spec("nginx", 1)), ("y", spec("redis", 2))]), &eligible(&["a", "b"]), &[], &no).unwrap();
        assert_eq!(p["web.x.1"], "b", "names compare as Docker lists them: {p:?}");
        assert!(p.values().filter(|n| *n == "a").count() == 1, "another image still goes there: {p:?}");
        let e = place_with(&s, "web", &svc(&[("x", spec("nginx", 1))]), &eligible(&["a"]), &[], &no).unwrap_err();
        assert!(e.contains("no node can take web.x.1: none can get its image nginx (it could not be pulled on a)"), "{e}");
    }

    #[test]
    fn a_workload_on_a_node_that_cannot_get_its_image_moves_to_one_that_can() {
        let mut s = state_with(&["a", "b"]);
        let all = eligible(&["a", "b"]);
        let one = svc(&[("x", spec("ui:44", 1))]);
        deploy(&mut s, "st", &one, [("st.x.1".to_string(), "a".to_string())].into());
        assert!(replacements(&s, &all, &Sick::default()).is_empty());
        let sick = Sick { images: vec![("a".to_string(), "ui:44".to_string())], ..Default::default() };
        assert_eq!(replacements(&s, &all, &sick), vec![("st".to_string(), [("st.x.1".to_string(), "b".to_string())].into())]);
        let worse = Sick { images: vec![("a".to_string(), "ui:44".to_string()), ("b".to_string(), "ui:44".to_string())], ..Default::default() };
        assert!(replacements(&s, &all, &worse).is_empty(), "no node can get it: it stays");
    }
}
