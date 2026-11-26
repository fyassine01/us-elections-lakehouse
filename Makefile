# Thin wrapper: every target forwards to scripts/lake.sh, which also works
# without make (Windows Git Bash: bash scripts/lake.sh <target>).
LAKE := bash scripts/lake.sh
TARGETS := help env config build up status smoke unit check psql stop down reset-dangerous \
           data-medsl data-census data-synthetic profile data check2 \
           up-nifi nifi-setup nifi-test check3 \
           up-stream simulate simulate-swing inspect-live check4 \
           test-rules bronze-batch silver-batch up-silver-live silver-live-once check5 \
           db-migrate gx check6 \
           gold-batch gold-live up-gold-live gold-sql inspect-gold check7 \
           up-mlflow train predict-live inspect-ml check8 \
           env-update up-airflow airflow dag-batch dag-live publish-dw maintain inspect-dw check9 \
           up-dashboard up-live-serving dashboard-test dashboard-smoke check10 \
           up-monitoring up-monitoring-system prom-check exporter-test metrics check11

.PHONY: $(TARGETS) logs
$(TARGETS):
	@$(LAKE) $@ $(if $(c),$(c)) $(if $(scope),--scope $(scope)) $(if $(dry),--dry-run) $(if $(live),--require-live) $(if $(q),--query $(q)) $(if $(run),--run-id $(run))

logs:  ## make logs s=kafka
	@$(LAKE) logs $(s)
