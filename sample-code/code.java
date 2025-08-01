import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static net.logstash.logback.argument.StructuredArguments.kv;

@Slf4j
@Service
@RequiredArgsConstructor
public class PriceEventServiceImpl implements PriceEventService {
	@Qualifier("redissonCacheService")
	private final CacheService cacheService;
	private final StockTradableService stockTradableService;
	private final CacheUtils cacheUtils;
	private final PortfolioService portfolioService;
	private final RatioCalculationPublisher ratioCalculationPublisher;
	private final ConcurrentHashMap<String, BigDecimal> stockTradableConcurrentHashMap =
			new ConcurrentHashMap<>();
	private final CacheProperties cacheProperties;
	private BigDecimal cacheExpireTime;
	private final ShortSellService shortSellService;
	private final SystemParameterService systemParameterService;
	private final StockTradablePriceEventService stockTradablePriceEventService;


	@Override
	public void handlePriceEvent(StockPriceDto.StockPrice priceDto) {
		initiateStockTradable();

		if (stockTradableConcurrentHashMap.isEmpty()) {
			return;
		}

		var stockTradable = stockTradableConcurrentHashMap.get(priceDto.getCode());
		if (Objects.isNull(stockTradable)) {
			return;
		}

		String cacheKeyTl = CacheConstant.PRICE_MAP_RATIO_TL;
		cacheService.saveMap(cacheKeyTl, priceDto.getCode(), priceDto, Duration.ZERO);

		String cacheKeyIdss = CacheConstant.PRICE_MAP_RATIO_IDSS;
		cacheService.saveMap(cacheKeyIdss, priceDto.getCode(), priceDto, Duration.ZERO);
	}

	private void initiateStockTradable() {
		if (!Objects.isNull(stockTradableConcurrentHashMap.get("expiredTime")) && stockTradableConcurrentHashMap.get("expiredTime").compareTo(BigDecimal.valueOf(System.currentTimeMillis())) > 0) {
			// cache is not yet expired
			return;
		}

		cacheExpireTime = BigDecimal.valueOf(System.currentTimeMillis() +
				cacheProperties.getPriceStockTradableMapTtl().toMillis());
		stockTradableConcurrentHashMap.clear();
		stockTradableConcurrentHashMap.putAll(stockTradableService.findAllCached().stream()
				.filter(StockTradableResponse::isEnabled)
				.collect(Collectors.toMap(StockTradableResponse::getCode, StockTradableResponse::getHaircut, (o, o2) -> o)));
		stockTradableConcurrentHashMap.put("expiredTime", cacheExpireTime);
	}

	@Scheduled(cron = "${application.cron.price-debounce}")
	public void eventDebouncer() {
		String cacheKey = CacheConstant.LOCK_KEY_PRICE_DEBOUNCE;
		Duration ttl = cacheUtils.getTtl(cacheKey);
		String priceMapKeyTl = CacheConstant.PRICE_MAP_RATIO_TL;
		String priceMapKeyIdss = CacheConstant.PRICE_MAP_RATIO_IDSS;

		var ack = cacheService.tryset(cacheKey, ttl);
		if (!ack) {
			// debounce process still running, return early
			return;
		}
		// lock
		try {
			processTLPriceEvent(priceMapKeyTl);
		} catch (RuntimeException ex) {
			log.error("exception at price debouncer. error message: {}", ex.getMessage());
		} finally {
			// unlock
			cacheService.evictKey(cacheKey);
		}
	}

	private void processTLPriceEvent(String priceMapKey) {
		try {
			final Map<String, StockPriceDto.StockPrice> stockCodes = cacheService.getAll(priceMapKey);
			Set<Long> idSet = new HashSet<>();
			Set<String> stockOwnedByUser = new HashSet<>();
			Long idToGetPrice = 0L;

			for (String stockCode : stockCodes.keySet()) {
				cacheService.removeKeyFromMap(priceMapKey, stockCode);
				Set<String> userHasPortfolio = portfolioService.getCachedUserPortfoliosByStockCode(stockCode);

				for (String s : userHasPortfolio) {
					Long id = Long.parseLong(s);
					idSet.add(id);
				}

				if (!CollectionUtils.isEmpty(userHasPortfolio)) {
					stockOwnedByUser.add(stockCode);
					idToGetPrice = userHasPortfolio.stream().findFirst().map(Long::parseLong).orElse(0L);
				}
			}

			idSet.forEach(id -> {
				RatioCalculationMessage ratioCalculationMessage = RatioCalculationMessage.builder()
						.sourceConstant(SourceConstant.PRICE_EVENT)
						.id(id)
						.build();
				ratioCalculationPublisher.publish(id.toString(), ratioCalculationMessage);
			});

			if (!CollectionUtils.isEmpty(stockOwnedByUser)) {
				stockTradablePriceEventService.handleStockTradableAlert(stockOwnedByUser, idToGetPrice);
			}
		} catch (RuntimeException ex) {
			log.error("error at price debouncer",
                    kv("exception", ex));
		}
	}
}