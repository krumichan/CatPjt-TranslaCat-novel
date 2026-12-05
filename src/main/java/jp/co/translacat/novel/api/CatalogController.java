package jp.co.translacat.novel.api;

import jp.co.translacat.novel.application.CatalogFacade;
import jp.co.translacat.novel.domain.CatalogModels;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/v1/novel/catalog/{platform}/snapshots")
public class CatalogController {
    private final CatalogFacade facade;

    public CatalogController(CatalogFacade facade) {
        this.facade = facade;
    }

    /** 指定プラットフォームのカタログ取得を、認証コンテキストの利用者として開始する。 */
    @PostMapping
    public CatalogModels.Snapshot start(@PathVariable String platform, @RequestAttribute("novel.actorId") long actor,
                                        @RequestBody CatalogModels.Start request) {
        return facade.start(actor, platform, request);
    }

    /** 認証コンテキストの利用者に対応するカタログ取得の状態を返す。 */
    @GetMapping("/{id}")
    public CatalogModels.Snapshot status(@PathVariable String id, @RequestAttribute("novel.actorId") long actor) {
        return facade.snapshot(actor, id);
    }

    /** カタログ取得で指定された項目の再試行を依頼する。 */
    @PostMapping("/{id}/items/{itemId}/retry")
    public CatalogModels.Snapshot retry(@PathVariable String id, @PathVariable String itemId,
                                        @RequestAttribute("novel.actorId") long actor, @RequestBody CatalogModels.Retry request) {
        return facade.retry(actor, id, itemId, request);
    }

    /** 指定されたカタログ取得のキャンセルを依頼する。 */
    @PostMapping("/{id}/cancel")
    public CatalogModels.Snapshot cancel(@PathVariable String id, @RequestAttribute("novel.actorId") long actor) {
        return facade.cancel(actor, id);
    }
}
