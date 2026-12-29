// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
#include <Hypervisor/Hypervisor.h>
#include <stdio.h>

int main(void) {
    hv_return_t status = hv_vm_create(NULL);
    printf("hv_vm_create=%x\n", (unsigned)status);
    if (status != HV_SUCCESS)
        return 1;
    hv_vcpu_t cpu;
    hv_vcpu_exit_t *exit = NULL;
    status = hv_vcpu_create(&cpu, &exit, NULL);
    printf("hv_vcpu_create=%x\n", (unsigned)status);
    if (status == HV_SUCCESS)
        status = hv_vcpu_destroy(cpu);
    return hv_vm_destroy() != HV_SUCCESS || status != HV_SUCCESS;
}
