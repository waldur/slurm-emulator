# Open OnDemand 4.2 as a site runs it (RPM install on Rocky 9), with the
# Waldur bridge installed as a system app. Apache runs in the foreground;
# per-user nginx (PUNs) are started by nginx_stage through sudo, as on a VM.
# Rocky 9 (supported to 2032), not 10: OnDemand 4.2 publishes no EL10 build
# for aarch64. The bridge runs on AppStream's Python 3.14 (bin/python), not
# EL9's system python3, which is 3.9 and past upstream end of life.
FROM rockylinux/rockylinux:9 AS base
RUN dnf -y install epel-release dnf-plugins-core \
 && dnf config-manager --set-enabled crb \
 && dnf -y module enable ruby:3.3 nodejs:22 \
 && dnf -y install https://yum.osc.edu/ondemand/4.2/ondemand-release-web-4.2-1.el9.noarch.rpm \
 && dnf -y install ondemand mod_auth_openidc openssh-clients python3.14 python3.14-pyyaml procps-ng \
 && dnf clean all

# Cluster logins (a real site gets them from LDAP/sssd). uids >= 1000:
# nginx_stage refuses to start a PUN for a system user (min_uid).
RUN for u in alice:2001 bob:2002 mallory:2003; do \
      groupadd -g "${u#*:}" "${u%%:*}" && useradd -M -d "/home/${u%%:*}" -u "${u#*:}" -g "${u#*:}" "${u%%:*}"; \
    done

# The login node OOD submits through (clusters.d submit_host): the emulator's
# SSH plane, which takes the connecting user's name as the cluster login.
RUN printf 'Host slurm\n  Port 2222\n  StrictHostKeyChecking no\n  UserKnownHostsFile /dev/null\n  LogLevel ERROR\n  BatchMode yes\n' \
      > /etc/ssh/ssh_config.d/50-slurm.conf

FROM base
COPY ood/clusters.d/ /etc/ood/config/clusters.d/
COPY ood/bridge-locations.conf /etc/ood/bridge-locations.conf
COPY ood/entrypoint.sh /usr/local/sbin/ood-entrypoint
COPY bridge/ /var/www/ood/apps/sys/waldur-bridge/
# Per-user nginx serves only system apps it has a config for, and the
# package wrote those before the bridge was copied in. A system app's config
# is the same for every user; generating it names one (-N: no PUN started).
RUN chmod 0755 /usr/local/sbin/ood-entrypoint \
 && /opt/ood/nginx_stage/sbin/nginx_stage app -u alice -r /sys/waldur-bridge -i /pun -N
ENTRYPOINT ["/usr/local/sbin/ood-entrypoint"]
